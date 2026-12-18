use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use foundry_auth::{Action, Identity, ResourceRef};
use foundry_scheduler::{CreateScheduleRequest, Schedule, ScheduleRun, UpdateScheduleRequest};
use foundry_snapshot::{AclRole, Grant, GranteeType, ResourceType, Stage};
use serde_json::{Value, json};

use crate::{ApiResult, GatewayState};

pub fn routes() -> Router<GatewayState> {
    Router::new()
        .route("/schedules", post(create_schedule).get(list_schedules))
        .route(
            "/schedules/{id}",
            get(get_schedule)
                .put(update_schedule)
                .delete(delete_schedule),
        )
        .route("/schedules/{id}/trigger", post(trigger_schedule))
}

async fn create_schedule(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(mut req): Json<CreateScheduleRequest>,
) -> ApiResult<(StatusCode, Json<Schedule>)> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &req.ingot),
            Action::Invoke,
        )
        .await?;
    if req.owner.is_empty() {
        req.owner = id.subject.clone();
    }
    let sched = if state.scheduler.has_store() {
        let owner_grant = Grant {
            id: String::new(),
            resource_type: ResourceType::Schedule,
            stage: Stage::Prod,
            resource_name: String::new(), // populated atomically with the new schedule ID
            grantee_type: GranteeType::User,
            grantee_id: id.subject.clone(),
            role: AclRole::Owner,
            granted_by: id.subject.clone(),
            granted_at: Utc::now(),
            derived_from: String::new(),
        };
        state
            .scheduler
            .create_with_owner_grant(req, Some(owner_grant))
            .await?
    } else {
        // Embedder constructed the scheduler without a durable store; create
        // the schedule in memory and persist the creator grant in the gateway's
        // ACL store (rolling back the schedule if the grant fails).
        let created = state.scheduler.create_with_owner_grant(req, None).await?;
        if let Err(e) = state
            .sharer
            .on_create(
                &id.subject,
                &ResourceRef::prod(ResourceType::Schedule, &created.id),
            )
            .await
        {
            let _ = state.scheduler.delete(&created.id).await;
            return Err(e.into());
        }
        created
    };
    Ok((StatusCode::CREATED, Json(sched)))
}

async fn list_schedules(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
) -> ApiResult<Json<Vec<Schedule>>> {
    let mut out = Vec::new();
    for s in state.scheduler.list() {
        if state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Schedule, &s.id),
                Action::View,
            )
            .await
            .is_ok()
        {
            out.push(s);
        }
    }
    Ok(Json(out))
}

async fn get_schedule(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(sched_id): Path<String>,
) -> ApiResult<Json<Value>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Schedule, &sched_id),
            Action::View,
        )
        .await?;
    let sched = state.scheduler.get(&sched_id)?;
    let recent_runs = state.scheduler.recent_runs(&sched_id).await;
    let mut v = serde_json::to_value(&sched).unwrap_or(json!({}));
    if let Some(obj) = v.as_object_mut() {
        obj.insert(
            "recent_runs".into(),
            serde_json::to_value(&recent_runs).unwrap_or(json!([])),
        );
    }
    Ok(Json(v))
}

async fn update_schedule(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(sched_id): Path<String>,
    Json(req): Json<UpdateScheduleRequest>,
) -> ApiResult<Json<Schedule>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Schedule, &sched_id),
            Action::Edit,
        )
        .await?;
    let updated = state.scheduler.update(&sched_id, req).await?;
    Ok(Json(updated))
}

async fn delete_schedule(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(sched_id): Path<String>,
) -> ApiResult<StatusCode> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Schedule, &sched_id),
            Action::Delete,
        )
        .await?;
    state.scheduler.delete(&sched_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn trigger_schedule(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(sched_id): Path<String>,
) -> ApiResult<Json<ScheduleRun>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Schedule, &sched_id),
            Action::Invoke,
        )
        .await?;
    let run = state.scheduler.trigger(&sched_id).await?;
    Ok(Json(run))
}
