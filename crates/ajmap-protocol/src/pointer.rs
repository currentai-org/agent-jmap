//! RFC 6901 JSON Pointer & RFC 8620 Section 3.7 `#resultReference` and `#creationId` resolution.

use serde_json::{Map, Value};
use std::collections::BTreeMap;

use crate::jmap::{Invocation, ResultReference};

/// Errors produced when resolving `#resultReference` JSON Pointers.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PointerError {
    #[error("both '{0}' and '#{0}' were specified in method arguments")]
    ConflictingProperty(String),
    #[error("invalid ResultReference object for property '{0}': {1}")]
    InvalidReferenceObject(String, String),
    #[error("no prior successful response matching resultOf='{result_of}' name='{name}'")]
    MissingTargetInvocation { result_of: String, name: String },
    #[error("JSON Pointer '{0}' must be empty or begin with '/'")]
    MalformedPointer(String),
    #[error("JSON Pointer segment '{segment}' did not resolve at path '{path}'")]
    UnresolvedSegment { path: String, segment: String },
}

/// Evaluates an RFC 6901 JSON Pointer with RFC 8620 Section 3.7 `*` wildcard array mapping.
///
/// Examples:
/// - `"/ids"` on `{"ids": ["a", "b"]}` -> `["a", "b"]`
/// - `"/list/*/latestSnapshotId"` on `{"list": [{"latestSnapshotId": "s1"}, {"latestSnapshotId": "s2"}]}` -> `["s1", "s2"]`
/// - `"/list/*/tags"` on `{"list": [{"tags": ["a", "b"]}, {"tags": ["c"]}]}` -> `["a", "b", "c"]` (flattened one level per RFC 8620)
pub fn resolve_json_pointer(doc: &Value, pointer: &str) -> Result<Value, PointerError> {
    if pointer.is_empty() {
        return Ok(doc.clone());
    }
    if !pointer.starts_with('/') {
        return Err(PointerError::MalformedPointer(pointer.to_string()));
    }

    let segments: Vec<String> = pointer[1..]
        .split('/')
        .map(unescape_pointer_segment)
        .collect();

    resolve_segments(doc, &segments, pointer)
}

fn unescape_pointer_segment(raw: &str) -> String {
    raw.replace("~1", "/").replace("~0", "~")
}

fn resolve_segments(current: &Value, segments: &[String], full_path: &str) -> Result<Value, PointerError> {
    if segments.is_empty() {
        return Ok(current.clone());
    }

    let seg = &segments[0];
    let rest = &segments[1..];

    if seg == "*" {
        let Value::Array(items) = current else {
            return Err(PointerError::UnresolvedSegment {
                path: full_path.to_string(),
                segment: "*".to_string(),
            });
        };

        let mut results = Vec::new();
        for item in items {
            let resolved = resolve_segments(item, rest, full_path)?;
            match resolved {
                Value::Array(sub_items) => results.extend(sub_items),
                other => results.push(other),
            }
        }
        return Ok(Value::Array(results));
    }

    match current {
        Value::Object(map) => {
            let next = map.get(seg).ok_or_else(|| PointerError::UnresolvedSegment {
                path: full_path.to_string(),
                segment: seg.clone(),
            })?;
            resolve_segments(next, rest, full_path)
        }
        Value::Array(arr) => {
            let idx: usize = seg.parse().map_err(|_| PointerError::UnresolvedSegment {
                path: full_path.to_string(),
                segment: seg.clone(),
            })?;
            let next = arr.get(idx).ok_or_else(|| PointerError::UnresolvedSegment {
                path: full_path.to_string(),
                segment: seg.clone(),
            })?;
            resolve_segments(next, rest, full_path)
        }
        _ => Err(PointerError::UnresolvedSegment {
            path: full_path.to_string(),
            segment: seg.clone(),
        }),
    }
}

/// Resolves all `#<property>` `ResultReference` entries in a method invocation's argument object
/// against prior `method_responses` from the same batched JMAP request.
pub fn resolve_result_references(
    arguments: &Value,
    previous_responses: &[Invocation],
) -> Result<Value, PointerError> {
    let Value::Object(map) = arguments else {
        return Ok(arguments.clone());
    };

    let mut resolved = Map::with_capacity(map.len());
    let mut deferred_refs: Vec<(String, ResultReference)> = Vec::new();

    for (key, val) in map {
        if let Some(target_prop) = key.strip_prefix('#') {
            if map.contains_key(target_prop) {
                return Err(PointerError::ConflictingProperty(target_prop.to_string()));
            }
            let rref: ResultReference = serde_json::from_value(val.clone()).map_err(|e| {
                PointerError::InvalidReferenceObject(key.clone(), e.to_string())
            })?;
            deferred_refs.push((target_prop.to_string(), rref));
        } else {
            resolved.insert(key.clone(), val.clone());
        }
    }

    for (target_prop, rref) in deferred_refs {
        let target_inv = previous_responses
            .iter()
            .find(|inv| inv.call_id == rref.result_of && inv.name == rref.name)
            .ok_or_else(|| PointerError::MissingTargetInvocation {
                result_of: rref.result_of.clone(),
                name: rref.name.clone(),
            })?;

        let value = resolve_json_pointer(&target_inv.arguments, &rref.path)?;
        resolved.insert(target_prop, value);
    }

    Ok(Value::Object(resolved))
}

/// Substitutes `#<creationId>` references inside JSON strings and object keys (e.g., `"threadId": "#t1"`
/// or `"update": { "#t1": { ... } }`) using the accumulated `created_ids` map from earlier `/set`
/// calls in the same batch.
pub fn substitute_created_ids(value: &Value, created_ids: &BTreeMap<String, String>) -> Value {
    if created_ids.is_empty() {
        return value.clone();
    }
    match value {
        Value::String(s) => {
            if let Some(cid) = s.strip_prefix('#') {
                if let Some(server_id) = created_ids.get(cid) {
                    return Value::String(server_id.clone());
                }
            }
            Value::String(s.clone())
        }
        Value::Array(arr) => Value::Array(
            arr.iter()
                .map(|v| substitute_created_ids(v, created_ids))
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                let new_key = if let Some(cid) = k.strip_prefix('#') {
                    created_ids.get(cid).cloned().unwrap_or_else(|| k.clone())
                } else {
                    k.clone()
                };
                out.insert(new_key, substitute_created_ids(v, created_ids));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolves_basic_pointer_and_escaped_keys() {
        let doc = json!({
            "ids": ["t1", "t2", "t3"],
            "meta": { "a/b": { "c~d": 42 } }
        });
        assert_eq!(resolve_json_pointer(&doc, "/ids").unwrap(), json!(["t1", "t2", "t3"]));
        assert_eq!(resolve_json_pointer(&doc, "/ids/1").unwrap(), json!("t2"));
        assert_eq!(resolve_json_pointer(&doc, "/meta/a~1b/c~0d").unwrap(), json!(42));
    }

    #[test]
    fn resolves_rfc8620_wildcard_with_flattening() {
        let doc = json!({
            "list": [
                { "id": "t1", "latestSnapshotId": "s1", "tags": ["rust", "sync"] },
                { "id": "t2", "latestSnapshotId": "s2", "tags": ["jmap"] }
            ]
        });
        assert_eq!(
            resolve_json_pointer(&doc, "/list/*/latestSnapshotId").unwrap(),
            json!(["s1", "s2"])
        );
        assert_eq!(
            resolve_json_pointer(&doc, "/list/*/tags").unwrap(),
            json!(["rust", "sync", "jmap"])
        );
    }

    #[test]
    fn resolves_result_references_and_detects_errors() {
        let prior = vec![Invocation::new(
            "AgentThread/query",
            json!({ "accountId": "acc1", "ids": ["thr_1", "thr_2"] }),
            "c0",
        )];

        let args = json!({
            "accountId": "acc1",
            "#ids": {
                "resultOf": "c0",
                "name": "AgentThread/query",
                "path": "/ids"
            }
        });

        let resolved = resolve_result_references(&args, &prior).unwrap();
        assert_eq!(
            resolved,
            json!({
                "accountId": "acc1",
                "ids": ["thr_1", "thr_2"]
            })
        );

        // Conflicting property detection
        let conflict = json!({
            "ids": ["x"],
            "#ids": { "resultOf": "c0", "name": "AgentThread/query", "path": "/ids" }
        });
        assert!(matches!(
            resolve_result_references(&conflict, &prior),
            Err(PointerError::ConflictingProperty(p)) if p == "ids"
        ));

        // Missing target call
        let missing = json!({
            "#ids": { "resultOf": "c99", "name": "AgentThread/query", "path": "/ids" }
        });
        assert!(matches!(
            resolve_result_references(&missing, &prior),
            Err(PointerError::MissingTargetInvocation { .. })
        ));
    }

    #[test]
    fn substitutes_created_ids_in_values_and_object_keys() {
        let mut created = BTreeMap::new();
        created.insert("t1".to_string(), "thr_01".to_string());
        created.insert("s1".to_string(), "snap_01".to_string());

        let args = json!({
            "accountId": "acc1",
            "update": {
                "#t1": {
                    "latestSnapshotId": "#s1",
                    "tags": ["#t1", "unchanged"]
                }
            }
        });

        let out = substitute_created_ids(&args, &created);
        assert_eq!(
            out,
            json!({
                "accountId": "acc1",
                "update": {
                    "thr_01": {
                        "latestSnapshotId": "snap_01",
                        "tags": ["thr_01", "unchanged"]
                    }
                }
            })
        );
    }
}
