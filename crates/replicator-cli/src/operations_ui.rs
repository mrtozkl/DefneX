use super::*;
use crate::metadata::operations::{Schedule, Table};

fn unavailable() -> Response {
    api_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "Management database unavailable.",
    )
}

pub(super) async fn schedules(State(state): State<Arc<UiState>>) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    match db.schedules().await {
        Ok(items) => Json(items).into_response(),
        Err(_) => unavailable(),
    }
}

pub(super) async fn save_schedule(
    State(state): State<Arc<UiState>>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    axum::Extension(permissions): axum::Extension<Permissions>,
    Json(input): Json<Schedule>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    audit.require(Permission::JobStart);
    if !permissions.allows(Permission::JobStart) {
        return api_error(StatusCode::FORBIDDEN, "Job start permission required.");
    }
    audit.target("job_id", &input.job_id);
    audit.target("every_minutes", &input.every_minutes.to_string());
    audit.target("next_ms", &input.next_ms.unwrap_or_default().to_string());
    match db.save_schedule(&input).await {
        Ok(true) => Json(json!({"saved":true})).into_response(),
        Ok(false) => api_error(
            StatusCode::CONFLICT,
            "Refresh schedules and workspace. Choose an enabled job and a future start time.",
        ),
        Err(_) => unavailable(),
    }
}

pub(super) async fn schema(
    State(state): State<Arc<UiState>>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    axum::Extension(permissions): axum::Extension<Permissions>,
    Json(input): Json<Table>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    audit.require(Permission::CatalogRead);
    if !permissions.allows(Permission::CatalogRead) {
        return api_error(StatusCode::FORBIDDEN, "Catalog read permission required.");
    }
    for s in [&input.database_id, &input.schema, &input.table] {
        if s.is_empty() || s.len() > 256 || s.contains('\0') {
            return api_error(
                StatusCode::BAD_REQUEST,
                "Select a saved connection, schema and table.",
            );
        }
    }
    audit.target("database_id", &input.database_id);
    audit.target("schema", &input.schema);
    audit.target("table", &input.table);
    audit.target(
        "capture",
        if input.revision.is_some() {
            "true"
        } else {
            "false"
        },
    );
    let connection = match selected_database(&state, &input.database_id).await {
        Ok(c) => c,
        Err(e) => return e,
    };
    let query = replicator_connectors::catalog::browse(
        &connection,
        Some(&input.schema),
        Some(&input.table),
    );
    let columns = match tokio::time::timeout(std::time::Duration::from_secs(12), query).await {
        Ok(Ok(items)) => json!(items),
        _ => {
            return api_error(
                StatusCode::BAD_GATEWAY,
                "Check the connection and catalog permissions.",
            )
        }
    };
    match db.workspace().await {
        Ok(ws) if ws.version == input.workspace_version => (),
        Ok(_) => {
            return api_error(
                StatusCode::CONFLICT,
                "Workspace changed. Reload before checking the schema.",
            )
        }
        Err(_) => return unavailable(),
    }
    match db.baseline(&input, &columns).await {
        Ok(Some(baseline)) => Json(json!({"baseline":baseline,"columns":columns})).into_response(),
        Ok(None) => api_error(
            StatusCode::CONFLICT,
            "Cannot save an empty or stale baseline. Compare again.",
        ),
        Err(_) => unavailable(),
    }
}

pub(super) async fn scheduler(state: Arc<UiState>) {
    let Some(db) = &state.metadata else { return };
    loop {
        match db.claim_due().await {
            Ok(Some((job, version, revision))) => {
                let started = launch_job(state.clone(), &job, Some(version)).await.is_ok();
                if db.record_launch(&job, revision, started).await.is_err() {
                    tracing::warn!("failed to record scheduled launch");
                }
                continue;
            }
            Err(_) => tracing::warn!("could not poll job schedules"),
            Ok(None) => (),
        }
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    }
}
