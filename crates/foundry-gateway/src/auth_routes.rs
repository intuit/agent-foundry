use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::Utc;
use foundry_auth::{Action, Identity, ResourceRef};
use foundry_core::FoundryError;
use foundry_snapshot::{
    AclRole, Grant, GranteeType, Group, GroupMember, ResourceType, SESSIONS_GROUP_ID, Stage,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{ApiResult, GatewayState};

pub fn routes() -> Router<GatewayState> {
    Router::new()
        .route("/whoami", get(whoami))
        .route(
            "/ingots/{name}/grants",
            get(list_grants_ingot).post(create_grant_ingot),
        )
        .route(
            "/ingots/{name}/grants/{grant_id}",
            delete(delete_grant_ingot),
        )
        .route(
            "/workflows/{name}/grants",
            get(list_grants_workflow).post(create_grant_workflow),
        )
        .route(
            "/workflows/{name}/grants/{grant_id}",
            delete(delete_grant_workflow),
        )
        .route(
            "/schedules/{id}/grants",
            get(list_grants_schedule).post(create_grant_schedule),
        )
        .route(
            "/schedules/{id}/grants/{grant_id}",
            delete(delete_grant_schedule),
        )
        .route(
            "/v1/workspaces/{id}/grants",
            get(list_grants_workspace).post(create_grant_workspace),
        )
        .route(
            "/v1/workspaces/{id}/grants/{grant_id}",
            delete(delete_grant_workspace),
        )
        .route("/groups", post(create_group).get(list_groups))
        .route("/groups/{id}", get(get_group).delete(delete_group))
        .route(
            "/groups/{id}/members",
            get(list_group_members).post(add_group_member),
        )
        .route(
            "/groups/{id}/members/{subject}",
            delete(remove_group_member),
        )
}

#[derive(Deserialize)]
struct CreateGrantBody {
    #[serde(default = "default_user")]
    grantee_type: GranteeType,
    grantee_id: String,
    role: AclRole,
}

fn default_user() -> GranteeType {
    GranteeType::User
}

#[derive(Deserialize)]
struct CreateGroupBody {
    #[serde(default)]
    id: String,
    name: String,
    #[serde(default)]
    description: String,
}

#[derive(Deserialize)]
struct AddMemberBody {
    subject: String,
}

async fn whoami(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
) -> ApiResult<Json<Value>> {
    let groups = state.store.list_groups_for_subject(&id.subject).await?;
    Ok(Json(json!({
        "subject": id.subject,
        "display_name": id.display_name,
        "email": id.email,
        "claim_groups": id.claim_groups,
        "groups": groups.into_iter().map(|g| g.id).collect::<Vec<_>>()
    })))
}

async fn list_grants_for(
    state: &GatewayState,
    id: &Identity,
    rt: ResourceType,
    name: &str,
) -> ApiResult<Json<Vec<Grant>>> {
    state
        .authorizer
        .check(id, &ResourceRef::prod(rt, name), Action::ManageGrants)
        .await?;
    Ok(Json(
        state
            .store
            .list_grants_for_resource(rt, Stage::Prod, name)
            .await?,
    ))
}

async fn create_grant_for(
    state: &GatewayState,
    id: &Identity,
    rt: ResourceType,
    name: &str,
    body: CreateGrantBody,
) -> ApiResult<(StatusCode, Json<Value>)> {
    state
        .authorizer
        .check(id, &ResourceRef::prod(rt, name), Action::ManageGrants)
        .await?;
    if rt == ResourceType::Workflow {
        // Catalog workflows (`wf_*`) are metadata containers rather than DAG
        // definitions, so they have no derived ingot grants.
        if name.starts_with("wf_") {
            let _ = state
                .store
                .get_catalog_item(crate::workflows::CAT_WORKFLOWS, name)
                .await?;
            let (parent, derived) = state
                .sharer
                .share_workflow(
                    id,
                    name,
                    body.grantee_type,
                    &body.grantee_id,
                    body.role,
                    &[],
                )
                .await?;
            return Ok((
                StatusCode::CREATED,
                Json(json!({ "grant": parent, "derived": derived })),
            ));
        }

        // Resolve the runtime workflow definition authoritatively by name from
        // durable storage (falling back to in-memory only when the durable store
        // has no active head record) so a peer gateway never skips derived ingot
        // grants or pays an O(all workflows) scan.
        let wf = match state.store.load_def_by_name(name).await {
            Ok(rec) => serde_json::from_value::<foundry_workflow::Workflow>(rec.body)
                .map_err(|e| FoundryError::Storage(format!("corrupt workflow definition: {e}")))?,
            Err(FoundryError::NotFound(_)) => state.workflows.get(name)?,
            Err(e) => return Err(e.into()),
        };

        // Viewer shares neither require nor derive ingot grants, so skip ingot
        // lookups for Viewer. For Invoker and higher, resolve referenced ingots
        // and propagate durable lookup errors.
        let mut existing_ingots = Vec::new();
        if body.role != AclRole::Viewer {
            for ing in wf.referenced_ingots() {
                let exists = if state.registry.get(&ing).is_ok() {
                    true
                } else {
                    match state.store.load_ingot(&ing).await {
                        Ok(r) => r.status != "deleted",
                        Err(FoundryError::NotFound(_)) => false,
                        Err(e) => return Err(e.into()),
                    }
                };
                if exists {
                    existing_ingots.push(ing);
                }
            }
        }
        let (parent, derived) = state
            .sharer
            .share_workflow(
                id,
                name,
                body.grantee_type,
                &body.grantee_id,
                body.role,
                &existing_ingots,
            )
            .await?;
        return Ok((
            StatusCode::CREATED,
            Json(json!({ "grant": parent, "derived": derived })),
        ));
    }
    let grant = state
        .store
        .create_grant(Grant {
            id: String::new(),
            resource_type: rt,
            stage: Stage::Prod,
            resource_name: name.to_string(),
            grantee_type: body.grantee_type,
            grantee_id: body.grantee_id,
            role: body.role,
            granted_by: id.subject.clone(),
            granted_at: Utc::now(),
            derived_from: String::new(),
        })
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(grant).unwrap()),
    ))
}

async fn delete_grant_for(
    state: &GatewayState,
    id: &Identity,
    rt: ResourceType,
    name: &str,
    grant_id: &str,
) -> ApiResult<StatusCode> {
    state
        .authorizer
        .check(id, &ResourceRef::prod(rt, name), Action::ManageGrants)
        .await?;
    // IDOR guard: ensure grant belongs to this resource!
    let existing = state.store.get_grant(grant_id).await?;
    if existing.resource_type != rt || existing.resource_name != name {
        return Err(FoundryError::NotFound(format!("grant {grant_id:?} not found")).into());
    }
    state.sharer.revoke(&id.subject, grant_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_grants_ingot(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<Json<Vec<Grant>>> {
    list_grants_for(&s, &id, ResourceType::Ingot, &name).await
}
async fn create_grant_ingot(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Json(b): Json<CreateGrantBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    create_grant_for(&s, &id, ResourceType::Ingot, &name, b).await
}
async fn delete_grant_ingot(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, gid)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    delete_grant_for(&s, &id, ResourceType::Ingot, &name, &gid).await
}

async fn list_grants_workflow(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<Json<Vec<Grant>>> {
    list_grants_for(&s, &id, ResourceType::Workflow, &name).await
}
async fn create_grant_workflow(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Json(b): Json<CreateGrantBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    create_grant_for(&s, &id, ResourceType::Workflow, &name, b).await
}
async fn delete_grant_workflow(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, gid)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    delete_grant_for(&s, &id, ResourceType::Workflow, &name, &gid).await
}

async fn list_grants_schedule(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<Json<Vec<Grant>>> {
    list_grants_for(&s, &id, ResourceType::Schedule, &name).await
}
async fn create_grant_schedule(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Json(b): Json<CreateGrantBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    create_grant_for(&s, &id, ResourceType::Schedule, &name, b).await
}
async fn delete_grant_schedule(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, gid)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    delete_grant_for(&s, &id, ResourceType::Schedule, &name, &gid).await
}

async fn list_grants_workspace(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<Json<Vec<Grant>>> {
    list_grants_for(&s, &id, ResourceType::Workspace, &name).await
}
async fn create_grant_workspace(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Json(b): Json<CreateGrantBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    create_grant_for(&s, &id, ResourceType::Workspace, &name, b).await
}
async fn delete_grant_workspace(
    State(s): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, gid)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    delete_grant_for(&s, &id, ResourceType::Workspace, &name, &gid).await
}

/// Group authorization helper:
/// - System identity has full access.
/// - Group creator (`created_by == id.subject`) can view and manage the group.
/// - Group members can view the group and its member list (`manage = false`),
///   and get `403 Forbidden` when attempting management (`manage = true`).
/// - Callers with no relationship to the group get `404 NotFound` (404-over-403).
async fn authorize_group(
    state: &GatewayState,
    id: &Identity,
    group_id: &str,
    manage: bool,
) -> ApiResult<Group> {
    let g = state.store.get_group(group_id).await?;
    if id.is_system || g.created_by == id.subject {
        return Ok(g);
    }
    let members = state.store.list_group_members(group_id).await?;
    let is_member = members.iter().any(|m| m.subject == id.subject);
    if !is_member {
        return Err(FoundryError::NotFound(format!("group {group_id:?} not found")).into());
    }
    if manage {
        return Err(
            FoundryError::Forbidden(format!("forbidden to manage group {group_id:?}")).into(),
        );
    }
    Ok(g)
}

async fn create_group(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(body): Json<CreateGroupBody>,
) -> ApiResult<(StatusCode, Json<Group>)> {
    if !id.is_system
        && (body.id == SESSIONS_GROUP_ID
            || body.id.starts_with("system:")
            || body.name.starts_with("system:"))
    {
        return Err(FoundryError::Forbidden("reserved group identifier".into()).into());
    }
    let g = state
        .store
        .create_group(Group {
            id: body.id,
            name: body.name,
            description: body.description,
            created_by: id.subject,
            created_at: Utc::now(),
        })
        .await?;
    Ok((StatusCode::CREATED, Json(g)))
}

async fn list_groups(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
) -> ApiResult<Json<Vec<Group>>> {
    if id.is_system {
        return Ok(Json(state.store.list_groups().await?));
    }
    let member_ids: std::collections::HashSet<String> = state
        .store
        .list_groups_for_subject(&id.subject)
        .await?
        .into_iter()
        .map(|g| g.id)
        .collect();
    let visible = state
        .store
        .list_groups()
        .await?
        .into_iter()
        .filter(|g| g.created_by == id.subject || member_ids.contains(&g.id))
        .collect();
    Ok(Json(visible))
}

async fn get_group(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(group_id): Path<String>,
) -> ApiResult<Json<Group>> {
    let g = authorize_group(&state, &id, &group_id, false).await?;
    Ok(Json(g))
}

async fn delete_group(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(group_id): Path<String>,
) -> ApiResult<StatusCode> {
    authorize_group(&state, &id, &group_id, true).await?;
    state.store.delete_group(&group_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_group_members(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(group_id): Path<String>,
) -> ApiResult<Json<Vec<GroupMember>>> {
    authorize_group(&state, &id, &group_id, false).await?;
    Ok(Json(state.store.list_group_members(&group_id).await?))
}

async fn add_group_member(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(group_id): Path<String>,
    Json(body): Json<AddMemberBody>,
) -> ApiResult<StatusCode> {
    authorize_group(&state, &id, &group_id, true).await?;
    state
        .store
        .add_group_member(GroupMember {
            group_id,
            subject: body.subject,
            added_by: id.subject,
            added_at: Utc::now(),
        })
        .await?;
    Ok(StatusCode::CREATED)
}

async fn remove_group_member(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((group_id, subject)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    authorize_group(&state, &id, &group_id, true).await?;
    state.store.remove_group_member(&group_id, &subject).await?;
    Ok(StatusCode::NO_CONTENT)
}
