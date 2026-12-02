//! # `ajmap-protocol`
//!
//! ADE-agnostic **JMAP for Agents** (`urn:currentai:params:jmap:agents:v1`) wire protocol types,
//! RFC 8620 `#resultReference` JSON Pointer resolver, and reusable async HTTP/SSE client.

pub mod jmap;
pub mod pointer;
pub mod types;

#[cfg(feature = "client")]
pub mod client;

/// RFC 8620 JMAP Core capability URN.
pub const CAPABILITY_CORE: &str = "urn:ietf:params:jmap:core";

/// Agent-JMAP v1 capability URN.
pub const CAPABILITY_AGENTS_V1: &str = "urn:currentai:params:jmap:agents:v1";

/// Standard data-type names in Agent-JMAP v1.
pub const TYPE_AGENT_THREAD: &str = "AgentThread";
pub const TYPE_AGENT_TURN: &str = "AgentTurn";
pub const TYPE_WORKSPACE_SNAPSHOT: &str = "WorkspaceSnapshot";
pub const TYPE_MEMORY_ENTRY: &str = "MemoryEntry";

/// All data types defined by `urn:currentai:params:jmap:agents:v1`.
pub const ALL_AGENT_TYPES: &[&str] = &[
    TYPE_AGENT_THREAD,
    TYPE_AGENT_TURN,
    TYPE_WORKSPACE_SNAPSHOT,
    TYPE_MEMORY_ENTRY,
];

pub use jmap::*;
pub use pointer::{resolve_json_pointer, resolve_result_references, substitute_created_ids, PointerError};
pub use types::*;

#[cfg(feature = "client")]
pub use client::{AjmapClient, ClientError, EventStream};
