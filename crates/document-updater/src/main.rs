use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use http::StatusCode;
use overleaf_config::{DocumentUpdaterConfig, WebApiConfig};
use overleaf_http::ApiError;
use overleaf_redis::{DOC_OPS_TTL_SECONDS, PersistedDoc, RedisStore, StoredDoc};
use reqwest::Url;
use serde::Serialize;
use serde_json::Value;
use tokio::net::TcpListener;
use tower_http::trace::TraceLayer;
use tracing::{error, info};

#[derive(Clone)]
struct AppState {
    redis: RedisStore,
    web_api: WebApiConfig,
    http: reqwest::Client,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .json()
        .init();

    let config = DocumentUpdaterConfig::from_env()?;
    let redis = RedisStore::connect_with_pubsub(&config.redis, &config.pubsub_redis).await?;
    let state = Arc::new(AppState {
        redis,
        web_api: config.web_api,
        http: reqwest::Client::new(),
    });

    let app = router(state).layer(TraceLayer::new_for_http());
    let listener = TcpListener::bind(config.listen_addr).await?;
    info!(addr = %config.listen_addr, "document-updater-rust listening");
    axum::serve(listener, app).await?;
    Ok(())
}

fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/status", get(status))
        .route("/health_check", get(health_check))
        .route("/health_check/redis", get(health_check))
        .route("/health_check/redis_cluster", get(health_check))
        .route(
            "/project/{project_id}/doc/{doc_id}",
            get(get_doc).post(set_doc),
        )
        .route("/project/{project_id}/doc/{doc_id}/peek", get(peek_doc))
        .route(
            "/project/{project_id}/doc/{doc_id}/comment/{comment_id}",
            get(not_implemented_get),
        )
        .route("/project/{project_id}/ranges", get(get_project_ranges))
        .route(
            "/project/{project_id}/doc",
            get(get_project_docs_and_flush_if_old),
        )
        .route(
            "/project/{project_id}/get_and_flush_if_old",
            post(get_project_docs_and_flush_if_old),
        )
        .route(
            "/project/{project_id}/last_updated_at",
            get(get_project_last_updated_at),
        )
        .route(
            "/project/{project_id}/clearState",
            post(clear_project_state),
        )
        .route(
            "/project/{project_id}/doc/{doc_id}/append",
            post(not_implemented_post),
        )
        .route(
            "/project/{project_id}/doc/{doc_id}/flush",
            post(not_implemented_post),
        )
        .route(
            "/project/{project_id}/doc/{doc_id}",
            delete(not_implemented_delete),
        )
        .route("/project/{project_id}/flush", post(not_implemented_post))
        .route("/project/{project_id}/block", post(block_project))
        .route("/project/{project_id}/unblock", post(unblock_project))
        .route("/project/{project_id}", post(not_implemented_post))
        .route("/project/{project_id}", delete(not_implemented_delete))
        .route("/project", delete(not_implemented_delete))
        .route("/flush_queued_projects", get(not_implemented_get))
        .route("/total", get(not_implemented_get))
        .with_state(state)
}

async fn status() -> &'static str {
    "document-updater-rust is alive"
}

async fn health_check(State(state): State<Arc<AppState>>) -> Result<StatusCode, ApiError> {
    state
        .redis
        .health_check()
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    Ok(StatusCode::OK)
}

async fn get_doc(
    State(state): State<Arc<AppState>>,
    Path((project_id, doc_id)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<GetDocResponse>, ApiError> {
    let from_version = query
        .get("fromVersion")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(-1);
    let doc = get_or_load_doc(&state, &project_id, &doc_id).await?;
    let ops = if from_version == -1 {
        Vec::new()
    } else {
        state
            .redis
            .get_previous_doc_ops(&doc_id, from_version, doc.version)
            .await
            .map_err(|err| ApiError::Internal(err.into()))?
    };
    let ot_type = doc.ot_type().to_string();

    Ok(Json(GetDocResponse {
        id: doc.id,
        lines: doc.lines,
        version: doc.version,
        ops,
        ranges: doc.ranges,
        pathname: doc.pathname,
        ttl_in_s: DOC_OPS_TTL_SECONDS,
        ot_type,
    }))
}

async fn peek_doc(
    State(state): State<Arc<AppState>>,
    Path((project_id, doc_id)): Path<(String, String)>,
) -> Result<Json<PeekDocResponse>, ApiError> {
    let doc = state
        .redis
        .get_doc(&project_id, &doc_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?
        .ok_or(ApiError::NotFound)?;

    Ok(Json(PeekDocResponse {
        id: doc.id,
        lines: doc.lines,
        version: doc.version,
    }))
}

async fn get_project_docs_and_flush_if_old(
    State(state): State<Arc<AppState>>,
    Path(project_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<ProjectDocResponse>>, ApiError> {
    let state_hash = query.get("state").map(String::as_str);
    let changed = state
        .redis
        .check_or_set_project_state(&project_id, state_hash)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    if changed {
        return Err(ApiError::Conflict);
    }

    let doc_ids = state
        .redis
        .get_project_doc_ids(&project_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    let mut docs = Vec::with_capacity(doc_ids.len());
    for doc_id in doc_ids {
        if let Some(doc) = state
            .redis
            .get_doc(&project_id, &doc_id)
            .await
            .map_err(|err| ApiError::Internal(err.into()))?
        {
            docs.push(ProjectDocResponse {
                id: doc.id,
                lines: doc.lines,
                version: doc.version,
            });
        }
    }

    Ok(Json(docs))
}

async fn get_project_last_updated_at(
    State(state): State<Arc<AppState>>,
    Path(project_id): Path<String>,
) -> Result<Json<LastUpdatedAtResponse>, ApiError> {
    let last_updated_at = state
        .redis
        .get_project_last_updated_at(&project_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    Ok(Json(LastUpdatedAtResponse { last_updated_at }))
}

async fn get_project_ranges(
    State(state): State<Arc<AppState>>,
    Path(project_id): Path<String>,
) -> Result<Json<ProjectRangesResponse>, ApiError> {
    let docs = state
        .redis
        .get_project_ranges(&project_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    Ok(Json(ProjectRangesResponse { docs }))
}

async fn clear_project_state(
    State(state): State<Arc<AppState>>,
    Path(project_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    state
        .redis
        .clear_project_state(&project_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    Ok(StatusCode::OK)
}

async fn block_project(
    State(state): State<Arc<AppState>>,
    Path(project_id): Path<String>,
) -> Result<Json<BlockProjectResponse>, ApiError> {
    let blocked = state
        .redis
        .block_project(&project_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    Ok(Json(BlockProjectResponse { blocked }))
}

async fn unblock_project(
    State(state): State<Arc<AppState>>,
    Path(project_id): Path<String>,
) -> Result<Json<UnblockProjectResponse>, ApiError> {
    let was_blocked = state
        .redis
        .unblock_project(&project_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    Ok(Json(UnblockProjectResponse { was_blocked }))
}

async fn set_doc() -> Result<StatusCode, ApiError> {
    Err(ApiError::NotImplemented(
        "setDoc requires ShareJS OT write-path migration",
    ))
}

async fn not_implemented_get() -> Result<StatusCode, ApiError> {
    Err(ApiError::NotImplemented(
        "route is not implemented in Rust yet",
    ))
}

async fn not_implemented_post() -> Result<StatusCode, ApiError> {
    Err(ApiError::NotImplemented(
        "route is not implemented in Rust yet",
    ))
}

async fn not_implemented_delete() -> Result<StatusCode, ApiError> {
    Err(ApiError::NotImplemented(
        "route is not implemented in Rust yet",
    ))
}

async fn get_or_load_doc(
    state: &AppState,
    project_id: &str,
    doc_id: &str,
) -> Result<StoredDoc, ApiError> {
    if let Some(doc) = state
        .redis
        .get_doc(project_id, doc_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?
    {
        return Ok(doc);
    }

    let persisted = fetch_doc_from_web(&state.http, &state.web_api, project_id, doc_id).await?;
    state
        .redis
        .put_doc_in_memory(project_id, doc_id, &persisted)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;
    state
        .redis
        .get_doc(project_id, doc_id)
        .await
        .map_err(|err| ApiError::Internal(err.into()))?
        .ok_or(ApiError::NotFound)
}

async fn fetch_doc_from_web(
    http: &reqwest::Client,
    web_api: &WebApiConfig,
    project_id: &str,
    doc_id: &str,
) -> Result<PersistedDoc, ApiError> {
    let mut url = Url::parse(&web_api.url).map_err(|err| ApiError::Internal(err.into()))?;
    url.set_path(&format!("/project/{project_id}/doc/{doc_id}"));

    let response = http
        .get(url)
        .basic_auth(&web_api.user, Some(&web_api.password))
        .send()
        .await
        .map_err(|err| ApiError::Internal(err.into()))?;

    match response.status() {
        StatusCode::OK => response
            .json::<PersistedDoc>()
            .await
            .map_err(|err| ApiError::Internal(err.into())),
        StatusCode::NOT_FOUND => Err(ApiError::NotFound),
        status => {
            error!(%status, "web API returned error while loading document");
            Err(ApiError::Internal(anyhow::anyhow!(
                "web API returned {status} while loading document"
            )))
        }
    }
}

#[derive(Serialize)]
struct GetDocResponse {
    id: String,
    lines: Value,
    version: i64,
    ops: Vec<Value>,
    ranges: Value,
    pathname: Option<String>,
    #[serde(rename = "ttlInS")]
    ttl_in_s: u64,
    #[serde(rename = "type")]
    ot_type: String,
}

#[derive(Serialize)]
struct PeekDocResponse {
    id: String,
    lines: Value,
    version: i64,
}

#[derive(Serialize)]
struct ProjectDocResponse {
    #[serde(rename = "_id")]
    id: String,
    lines: Value,
    #[serde(rename = "v")]
    version: i64,
}

#[derive(Serialize)]
struct LastUpdatedAtResponse {
    #[serde(rename = "lastUpdatedAt")]
    last_updated_at: Option<i64>,
}

#[derive(Serialize)]
struct ProjectRangesResponse {
    docs: Vec<overleaf_redis::ProjectRanges>,
}

#[derive(Serialize)]
struct BlockProjectResponse {
    blocked: bool,
}

#[derive(Serialize)]
struct UnblockProjectResponse {
    #[serde(rename = "wasBlocked")]
    was_blocked: bool,
}
