use super::*;
use axum::http::HeaderMap;
use replicator_connectors::synthetic::{self, Dataset, Progress};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(1);

pub(super) struct Job {
    title: String,
    total: usize,
    progress: Progress,
    result: Option<Result<Dataset>>,
}

pub(super) async fn start(
    State(state): State<Arc<UiState>>,
    axum::Extension(permissions): axum::Extension<Permissions>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    Json(mut input): Json<SyntheticRequest>,
) -> Response {
    if !synthetic_allowed(&audit, &permissions, &input) {
        return api_error(StatusCode::FORBIDDEN, "insufficient permissions");
    }
    let db = match selected_database(&state, &input.database_id).await {
        Ok(db) => db,
        Err(res) => return res,
    };
    let provider = match selected_llm(&state.config_path, &state.secrets_path, &mut input) {
        Ok(p) => p,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, e.message),
    };
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let progress = Progress::background();
    {
        let mut jobs = state.synthetic_jobs.lock().await;
        if jobs.values().filter(|j| j.result.is_none()).count() >= 4 || jobs.len() >= 32 {
            return api_error(
                StatusCode::TOO_MANY_REQUESTS,
                "Job queue full. Remove completed jobs or wait for a running job.",
            );
        }
        jobs.insert(
            id,
            Job {
                title: format!("{} · {}.{}", input.database_id, input.schema, input.table),
                total: input.rows,
                progress: progress.clone(),
                result: None,
            },
        );
    }
    audit.target("job_id", &id.to_string());
    let weak = Arc::downgrade(&state);
    tokio::spawn(async move {
        let result = tokio::spawn(async move {
            synthetic::run_controlled(&db, input, provider.as_ref(), progress).await
        })
        .await
        .unwrap_or_else(|_| Err(ReplicatorError::config("Synthetic worker stopped.")));
        if let Some(ui) = weak.upgrade() {
            if let Some(job) = ui.synthetic_jobs.lock().await.get_mut(&id) {
                job.result = Some(result);
            }
        }
        // Retain result files for an hour even when the browser disconnects.
        tokio::time::sleep(Duration::from_secs(3600)).await;
        if let Some(ui) = weak.upgrade() {
            ui.synthetic_jobs.lock().await.remove(&id);
        }
    });
    (StatusCode::ACCEPTED, Json(json!({"id":id}))).into_response()
}

pub(super) async fn list(State(state): State<Arc<UiState>>) -> Response {
    let jobs = state.synthetic_jobs.lock().await;
    let items=jobs.iter().rev().map(|(id,j)|{
        let s=j.progress.status();
        let (phase,error)=match &j.result {
            Some(Ok(_))=>("ready",None),
            Some(Err(_)) if s.cancelled=>("cancelled",None),
            Some(Err(e))=>("failed",Some(&e.message)),
            None if s.cancelled=>("cancelling",None),
            None if s.paused&&s.phase!="paused"=>("pausing",None),
            None=>(s.phase,None)
        };
        json!({"id":id,"title":j.title,"total":j.total,"completed":s.completed,"phase":phase,"error":error})
    }).collect::<Vec<_>>();
    ([(header::CACHE_CONTROL, "no-store")], Json(items)).into_response()
}

pub(super) async fn control(
    State(state): State<Arc<UiState>>,
    AxumPath((id, action)): AxumPath<(u64, String)>,
) -> Response {
    let mut jobs = state.synthetic_jobs.lock().await;
    let Some(j) = jobs.get(&id) else {
        return api_error(StatusCode::NOT_FOUND, "Unknown generation job.");
    };
    if j.result.is_some() && action == "remove" {
        jobs.remove(&id);
    } else if j.result.is_some() || !j.progress.command(&action) {
        return api_error(StatusCode::CONFLICT, "Action unavailable in this phase.");
    }
    Json(json!({"ok":true})).into_response()
}

pub(super) async fn result(
    State(state): State<Arc<UiState>>,
    AxumPath(id): AxumPath<u64>,
    headers: HeaderMap,
) -> Response {
    let mut jobs = state.synthetic_jobs.lock().await;
    let Some(j) = jobs.get_mut(&id) else {
        return api_error(StatusCode::NOT_FOUND, "Job expired or removed.");
    };
    let Some(Ok(dataset)) = &mut j.result else {
        return api_error(StatusCode::CONFLICT, "Result not ready.");
    };
    match dataset.download() {
        Ok(copy) => dataset_response(copy, headers),
        Err(_) => api_error(StatusCode::INTERNAL_SERVER_ERROR, "Cannot open result."),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NewProfile {
    name: String,
    protocol: Protocol,
    base_url: String,
    model: String,
    token: Option<String>,
}
impl NewProfile {
    fn provider(&self) -> Result<Provider> {
        if self.name.is_empty()
            || self.name.len() > 64
            || !self
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        {
            return Err(ReplicatorError::config(
                "Use a profile name with letters, digits, underscores or hyphens.",
            ));
        }
        let p = Provider {
            protocol: self.protocol,
            base_url: self.base_url.trim().into(),
            model: Some(self.model.trim().into()),
            api_key_env: None,
            api_key: self.token.clone().filter(|v| !v.is_empty()),
        };
        p.validate()?;
        Ok(p)
    }
}

fn save_profile(config: &Path, secrets: &Path, input: NewProfile) -> Result<()> {
    use crate::settings::{path_key, read_optional, replace_settings};
    let mut profile = input.provider()?;
    let file = config.with_file_name("llms.toml");
    if path_key(&file)? == path_key(config)?
        || path_key(&file)? == path_key(secrets)?
        || path_key(config)? == path_key(secrets)?
    {
        return Err(ReplicatorError::config(
            "Use separate workspace, secrets and provider files.",
        ));
    }
    let mut raw = read_optional(&file)?.unwrap_or_default();
    let existing = llm_providers(config)?;
    if existing.contains_key(&input.name) {
        return Err(ReplicatorError::config("Profile name already in use."));
    }
    let mut section = toml::Table::new();
    section.insert(
        "protocol".into(),
        toml::Value::try_from(profile.protocol)
            .map_err(|_| ReplicatorError::config("Invalid protocol."))?,
    );
    section.insert("base_url".into(), profile.base_url.into());
    section.insert("model".into(), profile.model.unwrap().into());
    let mut updated = None;
    if let Some(token) = profile.api_key.take() {
        if token.contains(['\n', '\r', '"']) || token.len() > 8192 {
            return Err(ReplicatorError::config("Invalid token."));
        }
        let mut bytes = [0; 12];
        getrandom::fill(&mut bytes)
            .map_err(|_| ReplicatorError::config("Cannot create token reference."))?;
        let key = format!("DEFNEX_LLM_{}", hex::encode_upper(bytes));
        let mut env = read_optional(secrets)?.unwrap_or_default();
        let mut values = parse_env_file(&env);
        values.insert(key.clone(), token.clone());
        env.push_str(&format!("\n{key}=\"{token}\"\n"));
        if parse_env_file(&env) != values {
            return Err(ReplicatorError::config("Cannot store this token."));
        }
        section.insert("api_key_env".into(), key.into());
        updated = Some(env);
    }
    raw.push_str(&format!(
        "\n[{}]\n{}",
        input.name,
        toml::to_string(&section).map_err(|_| ReplicatorError::config("Invalid settings."))?
    ));
    toml::from_str::<BTreeMap<String, Provider>>(&raw)
        .map_err(|_| ReplicatorError::config("Invalid profile."))?;
    if let Some(env) = updated {
        replace_settings(secrets, &env)?;
    }
    replace_settings(&file, &raw)
}
pub(super) async fn add_provider(
    State(state): State<Arc<UiState>>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    Json(input): Json<NewProfile>,
) -> Response {
    audit.target("profile", &input.name);
    let _guard = state.config_lock.write().await;
    match save_profile(&state.config_path, &state.secrets_path, input) {
        Ok(()) => Json(json!({"ok":true})).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.message),
    }
}
#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum Test {
    New(NewProfile),
    Saved {
        profile: String,
        model: Option<String>,
    },
}
pub(super) async fn test_provider(
    State(state): State<Arc<UiState>>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    Json(input): Json<Test>,
) -> Response {
    audit.target(
        "profile",
        match &input {
            Test::New(n) => &n.name,
            Test::Saved { profile, .. } => profile,
        },
    );
    let p = match input {
        Test::New(n) => n.provider(),
        Test::Saved { profile, model } => {
            resolved_provider(&state.config_path, &state.secrets_path, &profile).map(|mut p| {
                if model.is_some() {
                    p.model = model;
                }
                p
            })
        }
    };
    let result = match p {
        Ok(p) => p.test().await,
        Err(e) => Err(e),
    };
    match result {
        Ok(()) => Json(json!({"ok":true})).into_response(),
        Err(e) => api_error(StatusCode::UNPROCESSABLE_ENTITY, e.message),
    }
}
