//! Batched RFC 8620 `POST /jmap` execution engine with `#resultReference` and `#creationId` resolution.

use ajmap_protocol::{
    resolve_result_references, substitute_created_ids, AgentThreadCreate, AgentThreadFilter,
    AgentThreadPatch, AgentTurnCreate, AgentTurnFilter, ChangesRequest, ErrorType, GetRequest,
    Invocation, MemoryEntryCreate, MemoryEntryFilter, MemoryEntryPatch, MethodError, PointerError,
    QueryRequest, Request, Response, SetRequest, WorkspaceSnapshotCreate, WorkspaceSnapshotFilter,
    CAPABILITY_AGENTS_V1, CAPABILITY_CORE, TYPE_AGENT_THREAD, TYPE_AGENT_TURN, TYPE_MEMORY_ENTRY,
    TYPE_WORKSPACE_SNAPSHOT,
};
use serde_json::Value;
use std::collections::BTreeMap;

use crate::auth::AuthenticatedIdentity;
use crate::events::EventHub;
use crate::store::SqliteStore;

/// Executes a full RFC 8620 batched [`Request`] for an authenticated tenant.
pub fn execute_jmap_request(
    store: &SqliteStore,
    events: &EventHub,
    identity: &AuthenticatedIdentity,
    session_state: &str,
    request: Request,
) -> Response {
    let has_core = request.using.iter().any(|u| u == CAPABILITY_CORE);
    let has_agents = request.using.iter().any(|u| u == CAPABILITY_AGENTS_V1);

    let mut created_ids: BTreeMap<String, String> = request.created_ids.unwrap_or_default();
    let mut method_responses: Vec<Invocation> = Vec::with_capacity(request.method_calls.len());
    let mut mutated_states: BTreeMap<String, String> = BTreeMap::new();

    for call in request.method_calls {
        if !has_core {
            method_responses.push(Invocation::error(
                MethodError::new(
                    ErrorType::UnknownCapability,
                    format!("request 'using' must include '{CAPABILITY_CORE}'"),
                ),
                call.call_id,
            ));
            continue;
        }

        // 1. Resolve RFC 8620 #resultReference pointers against prior responses.
        let resolved_refs = match resolve_result_references(&call.arguments, &method_responses) {
            Ok(v) => v,
            Err(PointerError::ConflictingProperty(prop)) => {
                method_responses.push(Invocation::error(
                    MethodError::new(
                        ErrorType::InvalidArguments,
                        format!("both '{prop}' and '#{prop}' specified"),
                    ),
                    call.call_id,
                ));
                continue;
            }
            Err(e) => {
                method_responses.push(Invocation::error(
                    MethodError::new(ErrorType::InvalidResultReference, e.to_string()),
                    call.call_id,
                ));
                continue;
            }
        };

        // 2. Substitute #<creationId> references from prior /set calls in this batch.
        let resolved_args = substitute_created_ids(&resolved_refs, &created_ids);

        // 3. Dispatch method.
        let result = dispatch_method(
            store,
            identity,
            has_agents,
            &call.name,
            resolved_args,
            &mut created_ids,
            &mut mutated_states,
        );

        match result {
            Ok((resp_name, resp_args)) => {
                method_responses.push(Invocation::new(resp_name, resp_args, call.call_id));
            }
            Err(err) => {
                method_responses.push(Invocation::error(err, call.call_id));
            }
        }
    }

    // Broadcast consolidated StateChange to EventSource SSE subscribers for this account.
    if !mutated_states.is_empty() {
        events.publish(identity.account_id.clone(), mutated_states);
    }

    Response {
        method_responses,
        created_ids: (!created_ids.is_empty()).then_some(created_ids),
        session_state: session_state.to_string(),
    }
}

fn dispatch_method(
    store: &SqliteStore,
    identity: &AuthenticatedIdentity,
    has_agents_capability: bool,
    method: &str,
    args: Value,
    created_ids: &mut BTreeMap<String, String>,
    mutated_states: &mut BTreeMap<String, String>,
) -> Result<(String, Value), MethodError> {
    if method == "Core/echo" {
        return Ok(("Core/echo".to_string(), args));
    }

    let Some((type_name, action)) = method.split_once('/') else {
        return Err(MethodError::new(
            ErrorType::UnknownMethod,
            format!("unknown method '{method}'"),
        ));
    };

    if !matches!(
        type_name,
        TYPE_AGENT_THREAD | TYPE_AGENT_TURN | TYPE_WORKSPACE_SNAPSHOT | TYPE_MEMORY_ENTRY
    ) {
        return Err(MethodError::new(
            ErrorType::UnknownMethod,
            format!("unknown data type '{type_name}'"),
        ));
    }

    if !has_agents_capability {
        return Err(MethodError::new(
            ErrorType::UnknownCapability,
            format!("method '{method}' requires '{CAPABILITY_AGENTS_V1}' in 'using'"),
        ));
    }

    // Enforce multi-tenant account isolation before touching storage.
    verify_account_access(identity, &args, action == "set")?;

    match (type_name, action) {
        (_, "get") => {
            let req: GetRequest = parse_args(args)?;
            let resp = store.get_objects(type_name, &req)?;
            Ok((method.to_string(), to_value(resp)?))
        }
        (_, "changes") => {
            let req: ChangesRequest = parse_args(args)?;
            let resp = store.changes(type_name, &req)?;
            Ok((method.to_string(), to_value(resp)?))
        }
        (TYPE_AGENT_THREAD, "set") => {
            let req: SetRequest<AgentThreadCreate, AgentThreadPatch> = parse_args(args)?;
            let (resp, new_ids) = store.set_threads(&req)?;
            created_ids.extend(new_ids);
            if resp.new_state != resp.old_state {
                mutated_states.insert(TYPE_AGENT_THREAD.to_string(), resp.new_state.clone());
            }
            Ok((method.to_string(), to_value(resp)?))
        }
        (TYPE_AGENT_THREAD, "query") => {
            let req: QueryRequest<AgentThreadFilter> = parse_args(args)?;
            let resp = store.query_threads(&req)?;
            Ok((method.to_string(), to_value(resp)?))
        }
        (TYPE_AGENT_TURN, "set") => {
            let req: SetRequest<AgentTurnCreate> = parse_args(args)?;
            let (resp, new_ids) = store.set_turns(&req)?;
            created_ids.extend(new_ids);
            if resp.new_state != resp.old_state {
                mutated_states.insert(TYPE_AGENT_TURN.to_string(), resp.new_state.clone());
            }
            Ok((method.to_string(), to_value(resp)?))
        }
        (TYPE_AGENT_TURN, "query") => {
            let req: QueryRequest<AgentTurnFilter> = parse_args(args)?;
            let resp = store.query_turns(&req)?;
            Ok((method.to_string(), to_value(resp)?))
        }
        (TYPE_WORKSPACE_SNAPSHOT, "set") => {
            let req: SetRequest<WorkspaceSnapshotCreate> = parse_args(args)?;
            let (resp, new_ids) = store.set_snapshots(&req)?;
            created_ids.extend(new_ids);
            if resp.new_state != resp.old_state {
                mutated_states.insert(TYPE_WORKSPACE_SNAPSHOT.to_string(), resp.new_state.clone());
            }
            Ok((method.to_string(), to_value(resp)?))
        }
        (TYPE_WORKSPACE_SNAPSHOT, "query") => {
            let req: QueryRequest<WorkspaceSnapshotFilter> = parse_args(args)?;
            let resp = store.query_snapshots(&req)?;
            Ok((method.to_string(), to_value(resp)?))
        }
        (TYPE_MEMORY_ENTRY, "set") => {
            let req: SetRequest<MemoryEntryCreate, MemoryEntryPatch> = parse_args(args)?;
            let (resp, new_ids) = store.set_memories(&req)?;
            created_ids.extend(new_ids);
            if resp.new_state != resp.old_state {
                mutated_states.insert(TYPE_MEMORY_ENTRY.to_string(), resp.new_state.clone());
            }
            Ok((method.to_string(), to_value(resp)?))
        }
        (TYPE_MEMORY_ENTRY, "query") => {
            let req: QueryRequest<MemoryEntryFilter> = parse_args(args)?;
            let resp = store.query_memories(&req)?;
            Ok((method.to_string(), to_value(resp)?))
        }
        _ => Err(MethodError::new(
            ErrorType::UnknownMethod,
            format!("unknown method '{method}'"),
        )),
    }
}

fn verify_account_access(
    identity: &AuthenticatedIdentity,
    args: &Value,
    is_mutation: bool,
) -> Result<(), MethodError> {
    let account_id = args
        .get("accountId")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            MethodError::new(ErrorType::InvalidArguments, "missing string field 'accountId'")
        })?;

    if account_id != identity.account_id {
        return Err(MethodError::new(
            ErrorType::AccountNotFound,
            format!("account '{account_id}' not found or not accessible"),
        ));
    }

    if is_mutation && identity.read_only {
        return Err(MethodError::new(
            ErrorType::AccountReadOnly,
            format!("account '{account_id}' is read-only"),
        ));
    }

    Ok(())
}

fn parse_args<T: for<'de> serde::Deserialize<'de>>(args: Value) -> Result<T, MethodError> {
    serde_json::from_value(args)
        .map_err(|e| MethodError::new(ErrorType::InvalidArguments, e.to_string()))
}

fn to_value<T: serde::Serialize>(val: T) -> Result<Value, MethodError> {
    serde_json::to_value(val)
        .map_err(|e| MethodError::new(ErrorType::ServerFail, format!("serialization error: {e}")))
}
