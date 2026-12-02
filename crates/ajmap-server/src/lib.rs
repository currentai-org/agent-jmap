//! # `ajmap-server`
//!
//! Reference multi-tenant **Agent-JMAP v1** sync server built with Axum, SQLite WAL,
//! content-addressed SHA-256 blob storage, and real-time `EventSource` SSE push notifications.

pub mod auth;
pub mod blobs;
pub mod config;
pub mod events;
pub mod jmap_handler;
pub mod routes;
pub mod store;

pub use auth::{
    AuthProvider, AuthenticatedIdentity, CompositeAuth, JwtClaims, JwtHs256Auth, StaticTokenAuth,
};
pub use blobs::{BlobError, BlobStore};
pub use config::{ServerConfig, StaticAccountSpec};
pub use events::{AccountStateEvent, EventHub};
pub use routes::{build_router, AppState, ServerInitError};
pub use store::SqliteStore;
