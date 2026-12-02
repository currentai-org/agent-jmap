//! Axum HTTP router and handlers for `ajmap-server`.

use ajmap_protocol::{
    Account, AgentsCapabilities, CoreCapabilities, Request, Session, UploadResponse,
    CAPABILITY_AGENTS_V1, CAPABILITY_CORE,
};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use crate::auth::{
    extract_bearer_token, AuthProvider, AuthenticatedIdentity, CompositeAuth, JwtHs256Auth,
    StaticTokenAuth,
};
use crate::blobs::{BlobError, BlobStore};
use crate::config::ServerConfig;
use crate::events::EventHub;
use crate::jmap_handler::execute_jmap_request;
use crate::store::SqliteStore;

/// Shared server state passed to Axum handlers.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<ServerConfig>,
    pub store: SqliteStore,
    pub blobs: BlobStore,
    pub events: EventHub,
    pub auth: Arc<dyn AuthProvider>,
    pub session_state: String,
}

impl AppState {
    /// Initializes SQLite, blob storage, event hub, and default auth providers from [`ServerConfig`].
    pub fn from_config(config: ServerConfig) -> Result<Self, ServerInitError> {
        let store = SqliteStore::open(&config.sqlite_path)?;
        let blobs = BlobStore::new(&config.blob_dir)?;
        let events = EventHub::new(config.event_channel_capacity);

        let mut providers: Vec<Arc<dyn AuthProvider>> = Vec::new();
        if !config.static_tokens.is_empty() {
            providers.push(Arc::new(StaticTokenAuth::new(config.static_tokens.clone())));
        }
        if let Some(secret) = &config.jwt_hs256_secret {
            providers.push(Arc::new(JwtHs256Auth::new(secret.as_bytes().to_vec())));
        }
        let auth: Arc<dyn AuthProvider> = Arc::new(CompositeAuth::new(providers));

        Ok(Self {
            config: Arc::new(config),
            store,
            blobs,
            events,
            auth,
            session_state: "session-1".to_string(),
        })
    }

    /// Replaces the authentication provider with a custom [`AuthProvider`] implementation.
    pub fn with_auth(mut self, auth: Arc<dyn AuthProvider>) -> Self {
        self.auth = auth;
        self
    }

    fn authenticate(&self, headers: &HeaderMap) -> Result<AuthenticatedIdentity, HttpError> {
        let raw = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| HttpError::unauthorized("missing Authorization header"))?;
        let token = extract_bearer_token(raw)
            .ok_or_else(|| HttpError::unauthorized("expected Authorization: Bearer <token>"))?;
        self.auth
            .authenticate(token)
            .ok_or_else(|| HttpError::unauthorized("invalid or expired bearer token"))
    }

    fn resolve_base_url(&self, headers: &HeaderMap) -> String {
        if let Some(configured) = &self.config.base_url {
            return configured.trim_end_matches('/').to_string();
        }
        if let Some(host) = headers.get(header::HOST).and_then(|h| h.to_str().ok()) {
            let proto = headers
                .get("x-forwarded-proto")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("http");
            return format!("{proto}://{host}");
        }
        format!("http://{}", self.config.bind_addr)
    }
}

/// Errors encountered while initializing [`AppState`].
#[derive(Debug, thiserror::Error)]
pub enum ServerInitError {
    #[error("SQLite initialization error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("blob store initialization error: {0}")]
    Blob(#[from] BlobError),
}

/// Builds the full Agent-JMAP v1 Axum [`Router`].
pub fn build_router(state: AppState) -> Router {
    let max_upload = state.config.max_upload_bytes;
    let upload_router = Router::new()
        .route("/jmap/upload/{account_id}", post(handle_upload))
        .layer(DefaultBodyLimit::max(max_upload));

    Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/.well-known/jmap-agents", get(handle_session))
        .route("/jmap/session", get(handle_session))
        .route("/jmap", post(handle_jmap))
        .route(
            "/jmap/download/{account_id}/{blob_id}/{name}",
            get(handle_download),
        )
        .route("/jmap/events", get(handle_events))
        .merge(upload_router)
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn handle_healthz() -> impl IntoResponse {
    Json(json!({ "status": "ok", "protocol": CAPABILITY_AGENTS_V1 }))
}

async fn handle_session(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Session>, HttpError> {
    let identity = state.authenticate(&headers)?;
    let base = state.resolve_base_url(&headers);

    let core_cap = CoreCapabilities {
        max_size_upload: state.config.max_upload_bytes as u64,
        ..CoreCapabilities::default()
    };
    let agents_cap = AgentsCapabilities {
        max_snapshot_bytes: state.config.max_upload_bytes as u64,
        ..AgentsCapabilities::default()
    };

    let core_val = serde_json::to_value(&core_cap).unwrap_or(json!({}));
    let agents_val = serde_json::to_value(&agents_cap).unwrap_or(json!({}));

    let mut capabilities = BTreeMap::new();
    capabilities.insert(CAPABILITY_CORE.to_string(), core_val);
    capabilities.insert(CAPABILITY_AGENTS_V1.to_string(), agents_val.clone());

    let mut account_caps = BTreeMap::new();
    account_caps.insert(CAPABILITY_AGENTS_V1.to_string(), agents_val);

    let mut accounts = BTreeMap::new();
    accounts.insert(
        identity.account_id.clone(),
        Account {
            name: identity.username.clone(),
            is_personal: true,
            is_read_only: identity.read_only,
            account_capabilities: account_caps,
        },
    );

    let mut primary_accounts = BTreeMap::new();
    primary_accounts.insert(CAPABILITY_AGENTS_V1.to_string(), identity.account_id.clone());

    Ok(Json(Session {
        capabilities,
        accounts,
        primary_accounts,
        username: identity.username,
        api_url: format!("{base}/jmap"),
        download_url: format!("{base}/jmap/download/{{accountId}}/{{blobId}}/{{name}}"),
        upload_url: format!("{base}/jmap/upload/{{accountId}}"),
        event_source_url: format!(
            "{base}/jmap/events?types={{types}}&closeafter={{closeafter}}&ping={{ping}}"
        ),
        state: state.session_state.clone(),
    }))
}

async fn handle_jmap(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<Request>,
) -> Result<Json<ajmap_protocol::Response>, HttpError> {
    let identity = state.authenticate(&headers)?;
    let resp = execute_jmap_request(
        &state.store,
        &state.events,
        &identity,
        &state.session_state,
        request,
    );
    Ok(Json(resp))
}

async fn handle_upload(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<UploadResponse>), HttpError> {
    let identity = state.authenticate(&headers)?;
    if identity.account_id != account_id {
        return Err(HttpError::forbidden("cannot upload to another account"));
    }
    if identity.read_only {
        return Err(HttpError::forbidden("account is read-only"));
    }
    if body.len() > state.config.max_upload_bytes {
        return Err(HttpError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "upload exceeds maxSizeUpload",
        ));
    }

    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    let (blob_id, size) = state
        .blobs
        .put(&body)
        .map_err(|e| HttpError::internal(format!("blob write failed: {e}")))?;

    state
        .store
        .record_blob(&account_id, &blob_id, &content_type, size)
        .map_err(|e| HttpError::internal(format!("blob metadata write failed: {e}")))?;

    Ok((
        StatusCode::CREATED,
        Json(UploadResponse {
            account_id,
            blob_id,
            content_type,
            size,
        }),
    ))
}

async fn handle_download(
    State(state): State<AppState>,
    Path((account_id, blob_id, name)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let identity = state.authenticate(&headers)?;
    if identity.account_id != account_id {
        return Err(HttpError::forbidden("cannot download from another account"));
    }

    let record = state
        .store
        .get_blob_record(&account_id, &blob_id)
        .map_err(|e| HttpError::internal(format!("blob lookup failed: {e}")))?
        .ok_or_else(|| HttpError::not_found("blob not found for account"))?;

    let bytes = state.blobs.get(&blob_id).map_err(|e| match e {
        BlobError::InvalidBlobId(msg) => HttpError::new(StatusCode::BAD_REQUEST, msg),
        BlobError::NotFound(_) => HttpError::not_found("blob not found"),
        BlobError::Io(io) => HttpError::internal(format!("blob read failed: {io}")),
    })?;

    let safe_name = name.replace(['"', '\r', '\n'], "_");
    let mut resp_headers = HeaderMap::new();
    if let Ok(ct) = HeaderValue::from_str(&record.content_type) {
        resp_headers.insert(header::CONTENT_TYPE, ct);
    }
    if let Ok(etag) = HeaderValue::from_str(&format!("\"{}\"", record.blob_id)) {
        resp_headers.insert(header::ETAG, etag);
    }
    resp_headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=31536000, immutable"),
    );
    if let Ok(disp) = HeaderValue::from_str(&format!("inline; filename=\"{safe_name}\"")) {
        resp_headers.insert(header::CONTENT_DISPOSITION, disp);
    }

    Ok((StatusCode::OK, resp_headers, bytes).into_response())
}

#[derive(Debug, Deserialize)]
struct EventsQuery {
    #[serde(default = "default_types")]
    types: String,
    #[serde(default = "default_closeafter")]
    closeafter: String,
    #[serde(default = "default_ping")]
    ping: u64,
}

fn default_types() -> String {
    "*".to_string()
}

fn default_closeafter() -> String {
    "no".to_string()
}

fn default_ping() -> u64 {
    30
}

async fn handle_events(
    State(state): State<AppState>,
    Query(query): Query<EventsQuery>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let identity = state.authenticate(&headers)?;

    let type_filter: Option<Vec<String>> = if query.types.trim().is_empty() || query.types.trim() == "*"
    {
        None
    } else {
        Some(
            query
                .types
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
        )
    };
    let close_after_state = query.closeafter.eq_ignore_ascii_case("state");
    let target_account = identity.account_id;

    // Subscribe BEFORE returning the SSE stream so no events are missed once headers arrive.
    let rx = state.events.subscribe();
    let broadcast_stream = BroadcastStream::new(rx);

    let sse_stream = futures::stream::unfold(
        (broadcast_stream, false),
        move |(mut stream, done)| {
            let target_account = target_account.clone();
            let type_filter = type_filter.clone();
            async move {
                if done {
                    return None;
                }
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(ev) => {
                            if ev.account_id != target_account {
                                continue;
                            }
                            if let Some(sc) = ev.to_filtered_state_change(type_filter.as_deref()) {
                                if let Ok(data) = serde_json::to_string(&sc) {
                                    let event = Event::default().event("state").data(data);
                                    return Some((Ok::<Event, Infallible>(event), (stream, close_after_state)));
                                }
                            }
                        }
                        Err(BroadcastStreamRecvError::Lagged(_)) => {
                            // Subscriber fell behind; keep streaming newer events.
                            continue;
                        }
                    }
                }
                None
            }
        },
    );

    let sse = Sse::new(sse_stream);
    if query.ping > 0 {
        Ok(sse
            .keep_alive(
                KeepAlive::new()
                    .interval(Duration::from_secs(query.ping))
                    .text("ping"),
            )
            .into_response())
    } else {
        Ok(sse.into_response())
    }
}

/// RFC 7807 / JMAP-friendly HTTP error response.
struct HttpError {
    status: StatusCode,
    detail: String,
}

impl HttpError {
    fn new(status: StatusCode, detail: impl Into<String>) -> Self {
        Self {
            status,
            detail: detail.into(),
        }
    }

    fn unauthorized(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, detail)
    }

    fn forbidden(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, detail)
    }

    fn not_found(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, detail)
    }

    fn internal(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, detail)
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let body = Json(json!({
            "type": "urn:ietf:params:jmap:error:http",
            "status": self.status.as_u16(),
            "detail": self.detail,
        }));
        (self.status, body).into_response()
    }
}
