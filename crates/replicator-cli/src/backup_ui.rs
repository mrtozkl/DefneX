use super::{api_error, central_required, AuditContext, UiState};
use crate::metadata::{backup::Request, retention::Error};
use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Extension, Json,
};
use std::sync::Arc;

pub(super) async fn status(State(state): State<Arc<UiState>>) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    match db.backup_status().await {
        Ok(v) => ([(header::CACHE_CONTROL, "no-store")], Json(v)).into_response(),
        Err(_) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Cannot read backup history.",
        ),
    }
}

async fn submit(
    state: Arc<UiState>,
    audit: AuditContext,
    input: Request,
    action: &str,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    match db.queue_backup(action, input, &audit.actor()).await {
        Ok(v) => {
            audit.target("job_id", &v["job_id"].to_string());
            (StatusCode::ACCEPTED, Json(v)).into_response()
        }
        Err(Error::Conflict) => api_error(
            StatusCode::CONFLICT,
            "Backup agent unavailable, busy or changed. Refresh and check the backup and recovery target.",
        ),
        Err(Error::Invalid(msg)) => api_error(StatusCode::BAD_REQUEST, msg),
        Err(Error::Store(_)) => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Cannot queue backup operation.",
        ),
    }
}

pub(super) async fn run(
    State(s): State<Arc<UiState>>,
    Extension(a): Extension<AuditContext>,
    Json(input): Json<Request>,
) -> Response {
    submit(s, a, input, "backup").await
}
pub(super) async fn verify(
    State(s): State<Arc<UiState>>,
    Extension(a): Extension<AuditContext>,
    Json(input): Json<Request>,
) -> Response {
    submit(s, a, input, "verify").await
}
pub(super) async fn restore(
    State(s): State<Arc<UiState>>,
    Extension(a): Extension<AuditContext>,
    Json(input): Json<Request>,
) -> Response {
    submit(s, a, input, "restore").await
}
