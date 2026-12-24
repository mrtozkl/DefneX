use super::{api_error, central_required, AuditContext, UiState};
use crate::metadata::retention::{
    cleanup::{Change, Confirmation, Hold, Release, Settings},
    Error, Policy, Trigger,
};
use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Extension, Json,
};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

fn response(result: Result<Value, Error>) -> Response {
    match result {
        Ok(data) => ([(header::CACHE_CONTROL, "no-store")], Json(data)).into_response(),
        Err(Error::Invalid(message)) => api_error(StatusCode::BAD_REQUEST, message),
        Err(Error::Conflict) => api_error(
            StatusCode::CONFLICT,
            "Retention policy changed or is busy. Reload and retry.",
        ),
        Err(Error::Store(err)) => api_error(StatusCode::SERVICE_UNAVAILABLE, err.to_string()),
    }
}

pub(super) async fn status(State(state): State<Arc<UiState>>) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    response(db.retention_status().await)
}

pub(super) async fn configure_cleanup(
    State(state): State<Arc<UiState>>,
    Extension(audit): Extension<AuditContext>,
    Json(input): Json<Settings>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    audit.target("enabled", &input.enabled.to_string());
    audit.target("days", &input.days.to_string());
    response(
        db.change_cleanup(Change::Configure(input), &audit.actor())
            .await,
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Preview {
    version: i64,
    days: i32,
}

pub(super) async fn preview_cleanup(
    State(state): State<Arc<UiState>>,
    Json(input): Json<Preview>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    response(
        db.preview_cleanup(Some(input.version), Some(input.days))
            .await,
    )
}

pub(super) async fn run_cleanup(
    State(state): State<Arc<UiState>>,
    Extension(audit): Extension<AuditContext>,
    Json(input): Json<Confirmation>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    audit.target("batch_id", &input.batch_id.to_string());
    audit.target("records", &input.records.to_string());
    response(
        db.cleanup_batch(Some(input), &audit.actor())
            .await
            .and_then(|v| v.ok_or(Error::Conflict)),
    )
}

pub(super) async fn hold(
    State(state): State<Arc<UiState>>,
    Extension(audit): Extension<AuditContext>,
    Json(input): Json<Hold>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    response(db.change_cleanup(Change::Hold(input), &audit.actor()).await)
}

pub(super) async fn release(
    State(state): State<Arc<UiState>>,
    Extension(audit): Extension<AuditContext>,
    Json(input): Json<Release>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    audit.target("hold_id", &input.id.to_string());
    response(
        db.change_cleanup(Change::Release(input), &audit.actor())
            .await,
    )
}

pub(super) async fn preview(
    State(state): State<Arc<UiState>>,
    Json(policy): Json<Policy>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    response(db.preview_retention(policy).await)
}

pub(super) async fn save(
    State(state): State<Arc<UiState>>,
    Extension(audit): Extension<AuditContext>,
    Json(policy): Json<Policy>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    audit.target("expected_version", &policy.version.to_string());
    audit.target("enabled", &policy.enabled.to_string());
    audit.target("audit_days", &policy.audit_days.to_string());
    audit.target("run_days", &policy.run_days.to_string());
    audit.target("interval_minutes", &policy.interval_minutes.to_string());
    audit.target("batch_size", &policy.batch_size.to_string());
    audit.target("warn_mib", &policy.warn_mib.to_string());
    response(db.save_retention(policy, &audit.actor()).await)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Archive {
    version: i64,
}

pub(super) async fn export(
    State(state): State<Arc<UiState>>,
    Extension(audit): Extension<AuditContext>,
    Json(input): Json<Archive>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    audit.target("version", &input.version.to_string());
    let result = db
        .export_logs(Trigger::Console(input.version))
        .await
        .and_then(|v| v.ok_or(Error::Conflict));
    if let Ok(data) = &result {
        for field in ["objects", "records", "bytes"] {
            audit.target(field, &data[field].to_string());
        }
    }
    response(result)
}

pub(super) async fn archive(
    State(state): State<Arc<UiState>>,
    Extension(audit): Extension<AuditContext>,
    Json(input): Json<Archive>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    audit.target("version", &input.version.to_string());
    let result = db
        .archive_logs(Trigger::Console(input.version))
        .await
        .and_then(|v| v.ok_or(Error::Conflict));
    if let Ok(data) = &result {
        audit.target("audit_events", &data["audit_events"].to_string());
        audit.target("runs", &data["runs"].to_string());
    }
    response(result)
}
