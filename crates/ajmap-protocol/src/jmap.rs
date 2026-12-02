//! RFC 8620 JMAP Core wire types adapted for Agent-JMAP v1.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

use crate::{CAPABILITY_AGENTS_V1, CAPABILITY_CORE};

/// JMAP Session resource returned by `GET /.well-known/jmap-agents` and `GET /jmap/session`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Session {
    pub capabilities: BTreeMap<String, Value>,
    pub accounts: BTreeMap<String, Account>,
    pub primary_accounts: BTreeMap<String, String>,
    pub username: String,
    pub api_url: String,
    pub download_url: String,
    pub upload_url: String,
    pub event_source_url: String,
    pub state: String,
}

/// Account entry within a JMAP Session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    pub name: String,
    pub is_personal: bool,
    pub is_read_only: bool,
    pub account_capabilities: BTreeMap<String, Value>,
}

/// Capabilities metadata advertised under `urn:ietf:params:jmap:core`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoreCapabilities {
    pub max_size_upload: u64,
    pub max_concurrent_upload: u64,
    pub max_size_request: u64,
    pub max_concurrent_requests: u64,
    pub max_calls_in_request: u64,
    pub max_objects_in_get: u64,
    pub max_objects_in_set: u64,
    pub collation_algorithms: Vec<String>,
}

impl Default for CoreCapabilities {
    fn default() -> Self {
        Self {
            max_size_upload: 100 * 1024 * 1024,
            max_concurrent_upload: 4,
            max_size_request: 10 * 1024 * 1024,
            max_concurrent_requests: 8,
            max_calls_in_request: 64,
            max_objects_in_get: 500,
            max_objects_in_set: 500,
            collation_algorithms: vec![
                "i;ascii-casemap".to_string(),
                "i;unicode-casemap".to_string(),
            ],
        }
    }
}

/// Capabilities metadata advertised under `urn:currentai:params:jmap:agents:v1`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentsCapabilities {
    pub max_snapshot_bytes: u64,
    pub supported_snapshot_formats: Vec<String>,
    pub encryption_supported: bool,
    pub max_turns_per_batch: u64,
}

impl Default for AgentsCapabilities {
    fn default() -> Self {
        Self {
            max_snapshot_bytes: 100 * 1024 * 1024,
            supported_snapshot_formats: vec![
                "git-bundle-v2".to_string(),
                "unified-diff".to_string(),
            ],
            encryption_supported: true,
            max_turns_per_batch: 250,
        }
    }
}

/// RFC 8620 Request envelope submitted to `POST /jmap`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Request {
    pub using: Vec<String>,
    pub method_calls: Vec<Invocation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_ids: Option<BTreeMap<String, String>>,
}

impl Request {
    /// Creates a new Agent-JMAP v1 request with default capabilities (`core` + `agents:v1`).
    pub fn new(method_calls: Vec<Invocation>) -> Self {
        Self {
            using: vec![CAPABILITY_CORE.to_string(), CAPABILITY_AGENTS_V1.to_string()],
            method_calls,
            created_ids: None,
        }
    }

    /// Starts a fluent builder for constructing batched / pipelined requests.
    pub fn builder() -> RequestBuilder {
        RequestBuilder::new()
    }
}

/// Fluent builder for constructing batched RFC 8620 requests.
#[derive(Debug, Default)]
pub struct RequestBuilder {
    using: Vec<String>,
    method_calls: Vec<Invocation>,
    created_ids: BTreeMap<String, String>,
}

impl RequestBuilder {
    pub fn new() -> Self {
        Self {
            using: vec![CAPABILITY_CORE.to_string(), CAPABILITY_AGENTS_V1.to_string()],
            method_calls: Vec::new(),
            created_ids: BTreeMap::new(),
        }
    }

    pub fn using_capability(mut self, urn: impl Into<String>) -> Self {
        let urn = urn.into();
        if !self.using.contains(&urn) {
            self.using.push(urn);
        }
        self
    }

    pub fn call(
        mut self,
        method: impl Into<String>,
        arguments: Value,
        call_id: impl Into<String>,
    ) -> Self {
        self.method_calls
            .push(Invocation::new(method, arguments, call_id));
        self
    }

    pub fn call_typed<T: Serialize>(
        self,
        method: impl Into<String>,
        arguments: &T,
        call_id: impl Into<String>,
    ) -> Result<Self, serde_json::Error> {
        let val = serde_json::to_value(arguments)?;
        Ok(self.call(method, val, call_id))
    }

    /// Adds a call while injecting one or more `#<prop>` `ResultReference` fields into its arguments.
    pub fn call_with_refs<T: Serialize>(
        self,
        method: impl Into<String>,
        arguments: &T,
        refs: impl IntoIterator<Item = (String, ResultReference)>,
        call_id: impl Into<String>,
    ) -> Result<Self, serde_json::Error> {
        let mut val = serde_json::to_value(arguments)?;
        if let Value::Object(ref mut map) = val {
            for (prop, rref) in refs {
                let key = if prop.starts_with('#') {
                    prop
                } else {
                    format!("#{prop}")
                };
                // Remove plain property if it was serialized as null so there's no collision.
                let plain_key = key.trim_start_matches('#');
                if matches!(map.get(plain_key), Some(Value::Null)) {
                    map.remove(plain_key);
                }
                map.insert(key, serde_json::to_value(rref)?);
            }
        }
        Ok(self.call(method, val, call_id))
    }

    pub fn created_id(mut self, client_id: impl Into<String>, server_id: impl Into<String>) -> Self {
        self.created_ids.insert(client_id.into(), server_id.into());
        self
    }

    pub fn build(self) -> Request {
        Request {
            using: self.using,
            method_calls: self.method_calls,
            created_ids: if self.created_ids.is_empty() {
                None
            } else {
                Some(self.created_ids)
            },
        }
    }
}

/// RFC 8620 Response envelope returned by `POST /jmap`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Response {
    pub method_responses: Vec<Invocation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_ids: Option<BTreeMap<String, String>>,
    pub session_state: String,
}

impl Response {
    /// Finds a response invocation by its `call_id`.
    pub fn response_for(&self, call_id: &str) -> Option<&Invocation> {
        self.method_responses.iter().find(|inv| inv.call_id == call_id)
    }

    /// Parses the response arguments for `call_id` into `T`, returning `MethodError` if the
    /// server returned an `"error"` invocation.
    pub fn parse_response<T: for<'de> Deserialize<'de>>(
        &self,
        call_id: &str,
    ) -> Result<T, ResponseParseError> {
        let inv = self
            .response_for(call_id)
            .ok_or_else(|| ResponseParseError::MissingCallId(call_id.to_string()))?;
        if inv.name == "error" {
            let err: MethodError = serde_json::from_value(inv.arguments.clone())?;
            return Err(ResponseParseError::MethodError(err));
        }
        let parsed: T = serde_json::from_value(inv.arguments.clone())?;
        Ok(parsed)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ResponseParseError {
    #[error("missing response invocation for call_id '{0}'")]
    MissingCallId(String),
    #[error("JMAP method error: {0}")]
    MethodError(#[from] MethodError),
    #[error("JSON deserialization error: {0}")]
    Json(#[from] serde_json::Error),
}

/// RFC 8620 Invocation 3-tuple `[methodName, argumentsObject, callId]`.
#[derive(Debug, Clone, PartialEq)]
pub struct Invocation {
    pub name: String,
    pub arguments: Value,
    pub call_id: String,
}

impl Invocation {
    pub fn new(name: impl Into<String>, arguments: Value, call_id: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            arguments,
            call_id: call_id.into(),
        }
    }

    pub fn error(err: MethodError, call_id: impl Into<String>) -> Self {
        Self {
            name: "error".to_string(),
            arguments: serde_json::to_value(err).unwrap_or_else(|_| {
                serde_json::json!({ "type": "serverFail", "description": "failed to serialize error" })
            }),
            call_id: call_id.into(),
        }
    }

    pub fn is_error(&self) -> bool {
        self.name == "error"
    }
}

impl Serialize for Invocation {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (&self.name, &self.arguments, &self.call_id).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Invocation {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (name, arguments, call_id): (String, Value, String) =
            Deserialize::deserialize(deserializer)?;
        Ok(Self {
            name,
            arguments,
            call_id,
        })
    }
}

/// RFC 8620 Section 3.7 back-reference used under `#<propertyName>` argument keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultReference {
    pub result_of: String,
    pub name: String,
    pub path: String,
}

impl ResultReference {
    pub fn new(
        result_of: impl Into<String>,
        name: impl Into<String>,
        path: impl Into<String>,
    ) -> Self {
        Self {
            result_of: result_of.into(),
            name: name.into(),
            path: path.into(),
        }
    }
}

/// Standard `<Type>/get` request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetRequest {
    pub account_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub properties: Option<Vec<String>>,
}

/// Standard `<Type>/get` response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetResponse<T> {
    pub account_id: String,
    pub state: String,
    pub list: Vec<T>,
    pub not_found: Vec<String>,
}

/// Standard `<Type>/changes` request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangesRequest {
    pub account_id: String,
    pub since_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_changes: Option<u64>,
}

/// Standard `<Type>/changes` response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangesResponse {
    pub account_id: String,
    pub old_state: String,
    pub new_state: String,
    pub has_more_changes: bool,
    pub created: Vec<String>,
    pub updated: Vec<String>,
    pub destroyed: Vec<String>,
}

/// Standard `<Type>/set` request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    rename_all = "camelCase",
    bound(
        serialize = "C: Serialize, U: Serialize",
        deserialize = "C: Deserialize<'de>, U: Deserialize<'de>"
    )
)]
pub struct SetRequest<C, U = Value> {
    pub account_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_in_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create: Option<BTreeMap<String, C>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update: Option<BTreeMap<String, U>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destroy: Option<Vec<String>>,
}

impl<C, U> SetRequest<C, U> {
    pub fn new(account_id: impl Into<String>) -> Self {
        Self {
            account_id: account_id.into(),
            if_in_state: None,
            create: None,
            update: None,
            destroy: None,
        }
    }
}

/// Standard `<Type>/set` response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    rename_all = "camelCase",
    bound(serialize = "T: Serialize", deserialize = "T: Deserialize<'de>")
)]
pub struct SetResponse<T = Value> {
    pub account_id: String,
    pub old_state: String,
    pub new_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created: Option<BTreeMap<String, T>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated: Option<BTreeMap<String, Option<T>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destroyed: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_created: Option<BTreeMap<String, SetError>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_updated: Option<BTreeMap<String, SetError>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_destroyed: Option<BTreeMap<String, SetError>>,
}

/// Per-item error in a `<Type>/set` response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetError {
    #[serde(rename = "type")]
    pub error_type: SetErrorType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub properties: Option<Vec<String>>,
}

impl SetError {
    pub fn new(error_type: SetErrorType, description: impl Into<String>) -> Self {
        Self {
            error_type,
            description: Some(description.into()),
            properties: None,
        }
    }

    pub fn invalid_properties(
        description: impl Into<String>,
        properties: Vec<String>,
    ) -> Self {
        Self {
            error_type: SetErrorType::InvalidProperties,
            description: Some(description.into()),
            properties: Some(properties),
        }
    }
}

/// RFC 8620 Section 5.3 standard `SetError` types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SetErrorType {
    Forbidden,
    OverQuota,
    TooLarge,
    RateLimit,
    NotFound,
    InvalidPatch,
    WillDestroy,
    InvalidProperties,
    Singleton,
    AlreadyExists,
}

/// Standard `<Type>/query` request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    rename_all = "camelCase",
    bound(serialize = "F: Serialize", deserialize = "F: Deserialize<'de>")
)]
pub struct QueryRequest<F = Value> {
    pub account_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<F>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<Vec<Comparator>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_offset: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calculate_total: Option<bool>,
}

impl<F> QueryRequest<F> {
    pub fn new(account_id: impl Into<String>) -> Self {
        Self {
            account_id: account_id.into(),
            filter: None,
            sort: None,
            position: None,
            anchor: None,
            anchor_offset: None,
            limit: None,
            calculate_total: None,
        }
    }
}

/// RFC 8620 sort comparator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Comparator {
    pub property: String,
    #[serde(default = "default_true")]
    pub is_ascending: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collation: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Standard `<Type>/query` response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryResponse {
    pub account_id: String,
    pub query_state: String,
    pub can_calculate_changes: bool,
    pub position: u64,
    pub ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
}

/// RFC 8620 method-level error payload (returned as `["error", MethodError, callId]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{error_type:?}: {}", description.as_deref().unwrap_or(""))]
#[serde(rename_all = "camelCase")]
pub struct MethodError {
    #[serde(rename = "type")]
    pub error_type: ErrorType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl MethodError {
    pub fn new(error_type: ErrorType, description: impl Into<String>) -> Self {
        Self {
            error_type,
            description: Some(description.into()),
        }
    }
}

/// RFC 8620 standard method-level error types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ErrorType {
    ServerUnavailable,
    ServerFail,
    ServerPartialFail,
    UnknownMethod,
    InvalidArguments,
    InvalidResultReference,
    Forbidden,
    AccountNotFound,
    AccountNotSupportedByMethod,
    AccountReadOnly,
    CannotCalculateChanges,
    StateMismatch,
    UnknownCapability,
    AnchorNotFound,
    UnsupportedSort,
    UnsupportedFilter,
}

/// Response returned by `POST /jmap/upload/{accountId}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadResponse {
    pub account_id: String,
    pub blob_id: String,
    #[serde(rename = "type")]
    pub content_type: String,
    pub size: u64,
}

/// Real-time push payload delivered over `GET /jmap/events` (`event: state`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateChange {
    #[serde(rename = "@type")]
    pub object_type: String,
    pub changed: BTreeMap<String, BTreeMap<String, String>>,
}

impl StateChange {
    pub fn new(changed: BTreeMap<String, BTreeMap<String, String>>) -> Self {
        Self {
            object_type: "StateChange".to_string(),
            changed,
        }
    }
}

/// Helper for applying a `properties` projection on a serialized JMAP object (always keeping `id`).
pub fn project_properties(value: Value, properties: Option<&[String]>) -> Value {
    let Some(props) = properties else {
        return value;
    };
    let Value::Object(mut map) = value else {
        return value;
    };
    let mut out = Map::new();
    if let Some(id) = map.remove("id") {
        out.insert("id".to_string(), id);
    }
    for prop in props {
        if prop == "id" {
            continue;
        }
        if let Some(v) = map.remove(prop) {
            out.insert(prop.clone(), v);
        }
    }
    Value::Object(out)
}
