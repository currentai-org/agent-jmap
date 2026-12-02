//! Reusable async HTTP + EventSource SSE client for Agent-JMAP v1.

use bytes::Bytes;
use futures::{Stream, StreamExt};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use std::pin::Pin;
use url::Url;

use crate::jmap::{
    ChangesRequest, ChangesResponse, GetRequest, GetResponse, MethodError, QueryRequest,
    QueryResponse, Request, Response, ResponseParseError, Session, SetRequest, SetResponse,
    StateChange, UploadResponse,
};
use crate::types::{
    AgentThread, AgentThreadCreate, AgentThreadFilter, AgentThreadPatch, AgentTurn,
    AgentTurnCreate, AgentTurnFilter, MemoryEntry, MemoryEntryCreate, MemoryEntryFilter,
    MemoryEntryPatch, WorkspaceSnapshot, WorkspaceSnapshotCreate, WorkspaceSnapshotFilter,
};
use crate::{
    CAPABILITY_AGENTS_V1, TYPE_AGENT_THREAD, TYPE_AGENT_TURN, TYPE_MEMORY_ENTRY,
    TYPE_WORKSPACE_SNAPSHOT,
};

/// Errors returned by [`AjmapClient`].
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("invalid URL '{0}': {1}")]
    InvalidUrl(String, #[source] url::ParseError),
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("unexpected HTTP status {status}: {body}")]
    HttpStatus { status: u16, body: String },
    #[error("JSON serialization/deserialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("JMAP method error: {0}")]
    Method(#[from] MethodError),
    #[error("response parse error: {0}")]
    ResponseParse(#[from] ResponseParseError),
    #[error("session has no primary account for {0}")]
    NoPrimaryAccount(String),
}

/// Stream of real-time [`StateChange`] notifications parsed from `GET /jmap/events`.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<StateChange, ClientError>> + Send>>;

/// Async HTTP + EventSource SSE client for any Agent-JMAP v1 server.
#[derive(Debug, Clone)]
pub struct AjmapClient {
    http: reqwest::Client,
    base_url: Url,
    bearer_token: String,
    api_url: String,
    upload_url_template: String,
    download_url_template: String,
    event_source_url_template: String,
}

impl AjmapClient {
    /// Creates a client pointing at `base_url` (e.g., `http://127.0.0.1:8080`) with default
    /// Agent-JMAP endpoint templates. Call [`Self::discover`] to populate URLs from
    /// `/.well-known/jmap-agents`.
    pub fn new(
        base_url: impl AsRef<str>,
        bearer_token: impl Into<String>,
    ) -> Result<Self, ClientError> {
        let raw = base_url.as_ref().trim_end_matches('/');
        let parsed =
            Url::parse(raw).map_err(|e| ClientError::InvalidUrl(raw.to_string(), e))?;
        Ok(Self {
            http: reqwest::Client::new(),
            base_url: parsed,
            bearer_token: bearer_token.into(),
            api_url: format!("{raw}/jmap"),
            upload_url_template: format!("{raw}/jmap/upload/{{accountId}}"),
            download_url_template: format!("{raw}/jmap/download/{{accountId}}/{{blobId}}/{{name}}"),
            event_source_url_template: format!(
                "{raw}/jmap/events?types={{types}}&closeafter={{closeafter}}&ping={{ping}}"
            ),
        })
    }

    /// Creates a client and immediately runs session discovery against `GET /.well-known/jmap-agents`.
    pub async fn discover(
        base_url: impl AsRef<str>,
        bearer_token: impl Into<String>,
    ) -> Result<(Self, Session), ClientError> {
        let mut client = Self::new(base_url, bearer_token)?;
        let session = client.session().await?;
        client.apply_session(&session);
        Ok((client, session))
    }

    /// Updates internal endpoint templates from a discovered [`Session`].
    pub fn apply_session(&mut self, session: &Session) {
        self.api_url = session.api_url.clone();
        self.upload_url_template = session.upload_url.clone();
        self.download_url_template = session.download_url.clone();
        self.event_source_url_template = session.event_source_url.clone();
    }

    /// Returns the primary `accountId` for `urn:currentai:params:jmap:agents:v1` from a [`Session`].
    pub fn primary_account_id(session: &Session) -> Result<&str, ClientError> {
        session
            .primary_accounts
            .get(CAPABILITY_AGENTS_V1)
            .map(String::as_str)
            .ok_or_else(|| ClientError::NoPrimaryAccount(CAPABILITY_AGENTS_V1.to_string()))
    }

    fn auth_header(&self) -> String {
        format!("Bearer {}", self.bearer_token)
    }

    /// Fetches the JMAP Session resource from `GET /.well-known/jmap-agents`.
    pub async fn session(&self) -> Result<Session, ClientError> {
        let url = format!(
            "{}/.well-known/jmap-agents",
            self.base_url.as_str().trim_end_matches('/')
        );
        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.auth_header())
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(ClientError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json::<Session>().await?)
    }

    /// Sends a raw (possibly batched / pipelined) RFC 8620 [`Request`] to `POST /jmap`.
    pub async fn call(&self, request: &Request) -> Result<Response, ClientError> {
        let resp = self
            .http
            .post(&self.api_url)
            .header(AUTHORIZATION, self.auth_header())
            .json(request)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(ClientError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json::<Response>().await?)
    }

    async fn call_single<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        args: &Req,
    ) -> Result<Resp, ClientError> {
        let req = Request::builder().call_typed(method, args, "c0")?.build();
        let resp = self.call(&req).await?;
        Ok(resp.parse_response("c0")?)
    }

    // ------------------------------------------------------------------------
    // AgentThread convenience methods
    // ------------------------------------------------------------------------

    pub async fn get_threads(
        &self,
        req: &GetRequest,
    ) -> Result<GetResponse<AgentThread>, ClientError> {
        self.call_single(&format!("{TYPE_AGENT_THREAD}/get"), req)
            .await
    }

    pub async fn changes_threads(
        &self,
        req: &ChangesRequest,
    ) -> Result<ChangesResponse, ClientError> {
        self.call_single(&format!("{TYPE_AGENT_THREAD}/changes"), req)
            .await
    }

    pub async fn set_threads(
        &self,
        req: &SetRequest<AgentThreadCreate, AgentThreadPatch>,
    ) -> Result<SetResponse<AgentThread>, ClientError> {
        self.call_single(&format!("{TYPE_AGENT_THREAD}/set"), req)
            .await
    }

    pub async fn query_threads(
        &self,
        req: &QueryRequest<AgentThreadFilter>,
    ) -> Result<QueryResponse, ClientError> {
        self.call_single(&format!("{TYPE_AGENT_THREAD}/query"), req)
            .await
    }

    // ------------------------------------------------------------------------
    // AgentTurn convenience methods
    // ------------------------------------------------------------------------

    pub async fn get_turns(
        &self,
        req: &GetRequest,
    ) -> Result<GetResponse<AgentTurn>, ClientError> {
        self.call_single(&format!("{TYPE_AGENT_TURN}/get"), req)
            .await
    }

    pub async fn changes_turns(
        &self,
        req: &ChangesRequest,
    ) -> Result<ChangesResponse, ClientError> {
        self.call_single(&format!("{TYPE_AGENT_TURN}/changes"), req)
            .await
    }

    pub async fn set_turns(
        &self,
        req: &SetRequest<AgentTurnCreate>,
    ) -> Result<SetResponse<AgentTurn>, ClientError> {
        self.call_single(&format!("{TYPE_AGENT_TURN}/set"), req)
            .await
    }

    pub async fn query_turns(
        &self,
        req: &QueryRequest<AgentTurnFilter>,
    ) -> Result<QueryResponse, ClientError> {
        self.call_single(&format!("{TYPE_AGENT_TURN}/query"), req)
            .await
    }

    // ------------------------------------------------------------------------
    // WorkspaceSnapshot convenience methods
    // ------------------------------------------------------------------------

    pub async fn get_snapshots(
        &self,
        req: &GetRequest,
    ) -> Result<GetResponse<WorkspaceSnapshot>, ClientError> {
        self.call_single(&format!("{TYPE_WORKSPACE_SNAPSHOT}/get"), req)
            .await
    }

    pub async fn changes_snapshots(
        &self,
        req: &ChangesRequest,
    ) -> Result<ChangesResponse, ClientError> {
        self.call_single(&format!("{TYPE_WORKSPACE_SNAPSHOT}/changes"), req)
            .await
    }

    pub async fn set_snapshots(
        &self,
        req: &SetRequest<WorkspaceSnapshotCreate>,
    ) -> Result<SetResponse<WorkspaceSnapshot>, ClientError> {
        self.call_single(&format!("{TYPE_WORKSPACE_SNAPSHOT}/set"), req)
            .await
    }

    pub async fn query_snapshots(
        &self,
        req: &QueryRequest<WorkspaceSnapshotFilter>,
    ) -> Result<QueryResponse, ClientError> {
        self.call_single(&format!("{TYPE_WORKSPACE_SNAPSHOT}/query"), req)
            .await
    }

    // ------------------------------------------------------------------------
    // MemoryEntry convenience methods
    // ------------------------------------------------------------------------

    pub async fn get_memories(
        &self,
        req: &GetRequest,
    ) -> Result<GetResponse<MemoryEntry>, ClientError> {
        self.call_single(&format!("{TYPE_MEMORY_ENTRY}/get"), req)
            .await
    }

    pub async fn changes_memories(
        &self,
        req: &ChangesRequest,
    ) -> Result<ChangesResponse, ClientError> {
        self.call_single(&format!("{TYPE_MEMORY_ENTRY}/changes"), req)
            .await
    }

    pub async fn set_memories(
        &self,
        req: &SetRequest<MemoryEntryCreate, MemoryEntryPatch>,
    ) -> Result<SetResponse<MemoryEntry>, ClientError> {
        self.call_single(&format!("{TYPE_MEMORY_ENTRY}/set"), req)
            .await
    }

    pub async fn query_memories(
        &self,
        req: &QueryRequest<MemoryEntryFilter>,
    ) -> Result<QueryResponse, ClientError> {
        self.call_single(&format!("{TYPE_MEMORY_ENTRY}/query"), req)
            .await
    }

    // ------------------------------------------------------------------------
    // Binary Upload & Download
    // ------------------------------------------------------------------------

    /// Uploads a binary blob to `POST /jmap/upload/{accountId}`.
    pub async fn upload_blob(
        &self,
        account_id: &str,
        content_type: &str,
        data: impl Into<Bytes>,
    ) -> Result<UploadResponse, ClientError> {
        let url = self
            .upload_url_template
            .replace("{accountId}", account_id);
        let resp = self
            .http
            .post(url)
            .header(AUTHORIZATION, self.auth_header())
            .header(CONTENT_TYPE, content_type)
            .body(data.into())
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(ClientError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.json::<UploadResponse>().await?)
    }

    /// Downloads a binary blob from `GET /jmap/download/{accountId}/{blobId}/{name}`.
    pub async fn download_blob(
        &self,
        account_id: &str,
        blob_id: &str,
        name: &str,
    ) -> Result<Bytes, ClientError> {
        let url = self
            .download_url_template
            .replace("{accountId}", account_id)
            .replace("{blobId}", blob_id)
            .replace("{name}", name);
        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.auth_header())
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(ClientError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(resp.bytes().await?)
    }

    // ------------------------------------------------------------------------
    // Real-Time EventSource SSE Push
    // ------------------------------------------------------------------------

    /// Opens an RFC 8620 EventSource SSE stream (`GET /jmap/events`) yielding [`StateChange`] items.
    pub async fn subscribe_events(
        &self,
        types: Option<&[&str]>,
        ping_secs: Option<u64>,
    ) -> Result<EventStream, ClientError> {
        let types_param = match types {
            Some(list) if !list.is_empty() => list.join(","),
            _ => "*".to_string(),
        };
        let ping_param = ping_secs.unwrap_or(30).to_string();
        let url = self
            .event_source_url_template
            .replace("{types}", &types_param)
            .replace("{closeafter}", "no")
            .replace("{ping}", &ping_param);

        let resp = self
            .http
            .get(url)
            .header(AUTHORIZATION, self.auth_header())
            .header(ACCEPT, "text/event-stream")
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(ClientError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }

        let byte_stream = resp.bytes_stream();
        let event_stream = futures::stream::unfold(
            SseParserState {
                stream: Box::pin(byte_stream),
                buffer: String::new(),
                pending: std::collections::VecDeque::new(),
            },
            |mut state| async move {
                loop {
                    if let Some(item) = state.pending.pop_front() {
                        return Some((item, state));
                    }
                    match state.stream.next().await {
                        Some(Ok(chunk)) => {
                            let text = String::from_utf8_lossy(&chunk);
                            state.buffer.push_str(&text);
                            state.drain_frames();
                        }
                        Some(Err(e)) => {
                            return Some((Err(ClientError::Http(e)), state));
                        }
                        None => return None,
                    }
                }
            },
        );

        Ok(Box::pin(event_stream))
    }
}

struct SseParserState {
    stream: Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>,
    buffer: String,
    pending: std::collections::VecDeque<Result<StateChange, ClientError>>,
}

impl SseParserState {
    fn drain_frames(&mut self) {
        // Normalize CRLF to LF for robust SSE frame splitting.
        if self.buffer.contains('\r') {
            self.buffer = self.buffer.replace("\r\n", "\n");
        }
        while let Some(idx) = self.buffer.find("\n\n") {
            let frame = self.buffer[..idx].to_string();
            self.buffer.drain(..idx + 2);

            let mut event_name: Option<String> = None;
            let mut data_lines: Vec<&str> = Vec::new();

            for line in frame.lines() {
                if line.starts_with(':') || line.is_empty() {
                    continue;
                }
                if let Some(rest) = line.strip_prefix("event:") {
                    event_name = Some(rest.trim().to_string());
                } else if let Some(rest) = line.strip_prefix("data:") {
                    data_lines.push(rest.trim_start());
                }
            }

            if event_name.as_deref() == Some("state") && !data_lines.is_empty() {
                let payload = data_lines.join("\n");
                match serde_json::from_str::<StateChange>(&payload) {
                    Ok(sc) => self.pending.push_back(Ok(sc)),
                    Err(e) => self.pending.push_back(Err(ClientError::Json(e))),
                }
            }
        }
    }
}
