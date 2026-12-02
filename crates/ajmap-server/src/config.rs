//! Server configuration types for `ajmap-server`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;

/// Configuration for running an `ajmap-server` instance.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Socket address to bind when running as a standalone binary.
    pub bind_addr: SocketAddr,
    /// Public base URL advertised in the JMAP Session (`apiUrl`, `uploadUrl`, `downloadUrl`, `eventSourceUrl`).
    /// If `None`, the server derives it from the incoming `Host` header (or `http://<bind_addr>`).
    pub base_url: Option<String>,
    /// Path to the SQLite database file (or `:memory:` for ephemeral testing).
    pub sqlite_path: PathBuf,
    /// Directory where content-addressed SHA-256 blobs are stored.
    pub blob_dir: PathBuf,
    /// Maximum upload size in bytes for `POST /jmap/upload/{accountId}`.
    pub max_upload_bytes: usize,
    /// Static bearer token -> `(account_id, username)` map for simple/local multi-tenant deployments.
    pub static_tokens: HashMap<String, StaticAccountSpec>,
    /// Optional HS256 JWT signing secret for stateless multi-tenant JWT authentication.
    pub jwt_hs256_secret: Option<String>,
    /// Broadcast channel capacity for real-time SSE `StateChange` events.
    pub event_channel_capacity: usize,
}

/// Account metadata bound to a static bearer token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticAccountSpec {
    pub account_id: String,
    pub username: String,
    pub read_only: bool,
}

impl StaticAccountSpec {
    pub fn new(account_id: impl Into<String>, username: impl Into<String>) -> Self {
        Self {
            account_id: account_id.into(),
            username: username.into(),
            read_only: false,
        }
    }

    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 8787)),
            base_url: None,
            sqlite_path: PathBuf::from("./ajmap.db"),
            blob_dir: PathBuf::from("./ajmap-blobs"),
            max_upload_bytes: 100 * 1024 * 1024,
            static_tokens: HashMap::new(),
            jwt_hs256_secret: None,
            event_channel_capacity: 1024,
        }
    }
}
