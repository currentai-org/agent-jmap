//! SQLite WAL persistence layer for Agent-JMAP v1 state, objects, changelogs, and blob ownership.

use ajmap_protocol::{
    project_properties, AgentThread, AgentThreadCreate, AgentThreadFilter, AgentThreadPatch,
    AgentTurn, AgentTurnCreate, AgentTurnFilter, ChangesRequest, ChangesResponse, Comparator,
    ErrorType, GetRequest, GetResponse, MemoryEntry, MemoryEntryCreate, MemoryEntryFilter,
    MemoryEntryPatch, MethodError, QueryRequest, QueryResponse, SetError, SetErrorType, SetRequest,
    SetResponse, WorkspaceSnapshot, WorkspaceSnapshotCreate, WorkspaceSnapshotFilter,
    TYPE_AGENT_THREAD, TYPE_AGENT_TURN, TYPE_MEMORY_ENTRY, TYPE_WORKSPACE_SNAPSHOT,
};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// Format a monotonic integer state sequence as an opaque JMAP `StateToken`.
pub fn format_state(seq: u64) -> String {
    format!("s{seq}")
}

/// Parse an opaque JMAP `StateToken` produced by [`format_state`].
pub fn parse_state(token: &str) -> Option<u64> {
    token.strip_prefix('s')?.parse::<u64>().ok()
}

/// Metadata recorded per `(account_id, blob_id)` for tenant-isolated blob downloads.
#[derive(Debug, Clone)]
pub struct BlobRecord {
    pub account_id: String,
    pub blob_id: String,
    pub content_type: String,
    pub size_bytes: u64,
}

/// Thread-safe SQLite WAL backing store for `ajmap-server`.
#[derive(Clone)]
pub struct SqliteStore {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteStore {
    /// Opens (or creates) a SQLite database at `path` and runs schema initialization.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, rusqlite::Error> {
        let path_ref = path.as_ref();
        if path_ref != Path::new(":memory:") {
            if let Some(parent) = path_ref.parent() {
                if !parent.as_os_str().is_empty() {
                    let _ = std::fs::create_dir_all(parent);
                }
            }
        }

        let conn = if path_ref == Path::new(":memory:") {
            Connection::open_in_memory()?
        } else {
            Connection::open(path_ref)?
        };

        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS type_states (
                account_id TEXT NOT NULL,
                type_name  TEXT NOT NULL,
                state_seq  INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (account_id, type_name)
            );

            CREATE TABLE IF NOT EXISTS change_log (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id  TEXT NOT NULL,
                type_name   TEXT NOT NULL,
                state_seq   INTEGER NOT NULL,
                object_id   TEXT NOT NULL,
                change_kind TEXT NOT NULL CHECK (change_kind IN ('created', 'updated', 'destroyed'))
            );

            CREATE INDEX IF NOT EXISTS idx_change_log_lookup
                ON change_log (account_id, type_name, state_seq);

            CREATE TABLE IF NOT EXISTS objects (
                account_id TEXT NOT NULL,
                type_name  TEXT NOT NULL,
                id         TEXT NOT NULL,
                thread_id  TEXT,
                seq        INTEGER,
                data_json  TEXT NOT NULL,
                deleted    INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (account_id, type_name, id)
            );

            CREATE INDEX IF NOT EXISTS idx_objects_type_active
                ON objects (account_id, type_name, deleted);

            CREATE INDEX IF NOT EXISTS idx_objects_thread
                ON objects (account_id, type_name, thread_id, deleted);

            CREATE TABLE IF NOT EXISTS blob_metadata (
                account_id   TEXT NOT NULL,
                blob_id      TEXT NOT NULL,
                content_type TEXT NOT NULL,
                size_bytes   INTEGER NOT NULL,
                created_at   TEXT NOT NULL,
                PRIMARY KEY (account_id, blob_id)
            );
            ",
        )?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    // ------------------------------------------------------------------------
    // Blob ownership metadata
    // ------------------------------------------------------------------------

    pub fn record_blob(
        &self,
        account_id: &str,
        blob_id: &str,
        content_type: &str,
        size_bytes: u64,
    ) -> Result<(), MethodError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let now = Utc::now().to_rfc3339();
        conn.execute(
            "INSERT INTO blob_metadata (account_id, blob_id, content_type, size_bytes, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(account_id, blob_id) DO NOTHING",
            params![account_id, blob_id, content_type, size_bytes as i64, now],
        )
        .map_err(db_err)?;
        Ok(())
    }

    pub fn get_blob_record(
        &self,
        account_id: &str,
        blob_id: &str,
    ) -> Result<Option<BlobRecord>, MethodError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        conn.query_row(
            "SELECT account_id, blob_id, content_type, size_bytes
             FROM blob_metadata
             WHERE account_id = ?1 AND blob_id = ?2",
            params![account_id, blob_id],
            |row| {
                Ok(BlobRecord {
                    account_id: row.get(0)?,
                    blob_id: row.get(1)?,
                    content_type: row.get(2)?,
                    size_bytes: row.get::<_, i64>(3)? as u64,
                })
            },
        )
        .optional()
        .map_err(db_err)
    }

    // ------------------------------------------------------------------------
    // Generic <Type>/get and <Type>/changes
    // ------------------------------------------------------------------------

    pub fn get_objects(
        &self,
        type_name: &str,
        req: &GetRequest,
    ) -> Result<GetResponse<Value>, MethodError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let current_seq = get_state_seq(&conn, &req.account_id, type_name).map_err(db_err)?;
        let state = format_state(current_seq);

        let mut list = Vec::new();
        let mut not_found = Vec::new();

        match &req.ids {
            Some(ids) => {
                let mut stmt = conn
                    .prepare(
                        "SELECT data_json FROM objects
                         WHERE account_id = ?1 AND type_name = ?2 AND id = ?3 AND deleted = 0",
                    )
                    .map_err(db_err)?;
                for id in ids {
                    let row: Option<String> = stmt
                        .query_row(params![&req.account_id, type_name, id], |r| r.get(0))
                        .optional()
                        .map_err(db_err)?;
                    match row {
                        Some(json_str) => {
                            let val: Value = serde_json::from_str(&json_str).map_err(json_err)?;
                            list.push(project_properties(val, req.properties.as_deref()));
                        }
                        None => not_found.push(id.clone()),
                    }
                }
            }
            None => {
                let mut stmt = conn
                    .prepare(
                        "SELECT data_json FROM objects
                         WHERE account_id = ?1 AND type_name = ?2 AND deleted = 0
                         ORDER BY rowid ASC
                         LIMIT 500",
                    )
                    .map_err(db_err)?;
                let rows = stmt
                    .query_map(params![&req.account_id, type_name], |r| {
                        r.get::<_, String>(0)
                    })
                    .map_err(db_err)?;
                for row in rows {
                    let json_str = row.map_err(db_err)?;
                    let val: Value = serde_json::from_str(&json_str).map_err(json_err)?;
                    list.push(project_properties(val, req.properties.as_deref()));
                }
            }
        }

        Ok(GetResponse {
            account_id: req.account_id.clone(),
            state,
            list,
            not_found,
        })
    }

    pub fn changes(
        &self,
        type_name: &str,
        req: &ChangesRequest,
    ) -> Result<ChangesResponse, MethodError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let current_seq = get_state_seq(&conn, &req.account_id, type_name).map_err(db_err)?;

        let since_seq = parse_state(&req.since_state).ok_or_else(|| {
            MethodError::new(
                ErrorType::CannotCalculateChanges,
                format!("unrecognized sinceState '{}'", req.since_state),
            )
        })?;

        if since_seq > current_seq {
            return Err(MethodError::new(
                ErrorType::CannotCalculateChanges,
                format!(
                    "sinceState '{}' is ahead of current state '{}'",
                    req.since_state,
                    format_state(current_seq)
                ),
            ));
        }

        if since_seq == current_seq {
            return Ok(ChangesResponse {
                account_id: req.account_id.clone(),
                old_state: req.since_state.clone(),
                new_state: format_state(current_seq),
                has_more_changes: false,
                created: Vec::new(),
                updated: Vec::new(),
                destroyed: Vec::new(),
            });
        }

        let max_changes = req.max_changes.unwrap_or(u64::MAX).max(1) as usize;

        let mut stmt = conn
            .prepare(
                "SELECT state_seq, object_id, change_kind
                 FROM change_log
                 WHERE account_id = ?1 AND type_name = ?2 AND state_seq > ?3
                 ORDER BY state_seq ASC, id ASC",
            )
            .map_err(db_err)?;

        let rows = stmt
            .query_map(params![&req.account_id, type_name, since_seq as i64], |r| {
                Ok((
                    r.get::<_, i64>(0)? as u64,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .map_err(db_err)?;

        // Collapse transitions per object_id while enforcing max_changes on distinct object IDs.
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum NetChange {
            Created,
            Updated,
            Destroyed,
            Noop, // created then destroyed within the same delta window
        }

        let mut net: HashMap<String, NetChange> = HashMap::new();
        let mut order: Vec<String> = Vec::new();
        let mut last_included_seq = since_seq;
        let mut has_more_changes = false;

        for row in rows {
            let (seq, object_id, kind) = row.map_err(db_err)?;
            let is_new_obj = !net.contains_key(&object_id);
            if is_new_obj && net.len() >= max_changes {
                has_more_changes = true;
                break;
            }

            if is_new_obj {
                order.push(object_id.clone());
            }

            let updated_state = match (net.get(&object_id).copied(), kind.as_str()) {
                (None, "created") => NetChange::Created,
                (None, "updated") => NetChange::Updated,
                (None, "destroyed") => NetChange::Destroyed,
                (Some(NetChange::Created), "updated") => NetChange::Created,
                (Some(NetChange::Created), "destroyed") => NetChange::Noop,
                (Some(NetChange::Updated), "updated") => NetChange::Updated,
                (Some(NetChange::Updated), "destroyed") => NetChange::Destroyed,
                (Some(NetChange::Destroyed), "created") => NetChange::Updated,
                (Some(NetChange::Noop), "created") => NetChange::Created,
                (Some(prev), _) => prev,
                (None, _) => NetChange::Updated,
            };
            net.insert(object_id, updated_state);
            last_included_seq = seq;
        }

        let new_state = if has_more_changes {
            format_state(last_included_seq)
        } else {
            format_state(current_seq)
        };

        let mut created = Vec::new();
        let mut updated = Vec::new();
        let mut destroyed = Vec::new();

        for id in order {
            match net.get(&id).copied() {
                Some(NetChange::Created) => created.push(id),
                Some(NetChange::Updated) => updated.push(id),
                Some(NetChange::Destroyed) => destroyed.push(id),
                Some(NetChange::Noop) | None => {}
            }
        }

        Ok(ChangesResponse {
            account_id: req.account_id.clone(),
            old_state: req.since_state.clone(),
            new_state,
            has_more_changes,
            created,
            updated,
            destroyed,
        })
    }

    // ------------------------------------------------------------------------
    // AgentThread/set & AgentThread/query
    // ------------------------------------------------------------------------

    pub fn set_threads(
        &self,
        req: &SetRequest<AgentThreadCreate, AgentThreadPatch>,
    ) -> Result<(SetResponse<AgentThread>, BTreeMap<String, String>), MethodError> {
        let mut conn = self.conn.lock().map_err(lock_err)?;
        let tx = conn.transaction().map_err(db_err)?;

        let old_seq = get_state_seq(&tx, &req.account_id, TYPE_AGENT_THREAD).map_err(db_err)?;
        let old_state = format_state(old_seq);
        check_if_in_state(req.if_in_state.as_deref(), &old_state)?;

        let mut cur_seq = old_seq;
        let mut created_map = BTreeMap::new();
        let mut updated_map: BTreeMap<String, Option<AgentThread>> = BTreeMap::new();
        let mut destroyed_list = Vec::new();
        let mut not_created = BTreeMap::new();
        let mut not_updated = BTreeMap::new();
        let mut not_destroyed = BTreeMap::new();
        let mut created_id_pairs = BTreeMap::new();

        if let Some(creates) = &req.create {
            for (cid, input) in creates {
                if input.source_ade.trim().is_empty() {
                    not_created.insert(
                        cid.clone(),
                        SetError::invalid_properties(
                            "sourceAde must be non-empty",
                            vec!["sourceAde".to_string()],
                        ),
                    );
                    continue;
                }
                let now = Utc::now();
                let id = format!("thr_{}", Uuid::now_v7().simple());
                let thread = AgentThread {
                    id: id.clone(),
                    title: input.title.clone(),
                    source_ade: input.source_ade.clone(),
                    repo_fingerprint: input.repo_fingerprint.clone(),
                    repo_remote: input.repo_remote.clone(),
                    branch: input.branch.clone(),
                    latest_snapshot_id: input.latest_snapshot_id.clone(),
                    status: input.status,
                    tags: input.tags.clone(),
                    metadata: input.metadata.clone(),
                    created_at: now,
                    updated_at: now,
                };
                let json_str = serde_json::to_string(&thread).map_err(json_err)?;
                insert_object(&tx, &req.account_id, TYPE_AGENT_THREAD, &id, None, None, &json_str)
                    .map_err(db_err)?;
                cur_seq += 1;
                record_change(&tx, &req.account_id, TYPE_AGENT_THREAD, cur_seq, &id, "created")
                    .map_err(db_err)?;
                created_id_pairs.insert(cid.clone(), id);
                created_map.insert(cid.clone(), thread);
            }
        }

        if let Some(updates) = &req.update {
            for (id, patch) in updates {
                let existing =
                    load_object::<AgentThread>(&tx, &req.account_id, TYPE_AGENT_THREAD, id)
                        .map_err(db_err)?;
                let Some(mut thread) = existing else {
                    not_updated.insert(
                        id.clone(),
                        SetError::new(SetErrorType::NotFound, format!("AgentThread '{id}' not found")),
                    );
                    continue;
                };

                if let Some(title) = &patch.title {
                    thread.title = title.clone();
                }
                if let Some(ade) = &patch.source_ade {
                    if ade.trim().is_empty() {
                        not_updated.insert(
                            id.clone(),
                            SetError::invalid_properties(
                                "sourceAde must be non-empty",
                                vec!["sourceAde".to_string()],
                            ),
                        );
                        continue;
                    }
                    thread.source_ade = ade.clone();
                }
                if let Some(fp) = &patch.repo_fingerprint {
                    thread.repo_fingerprint = fp.clone();
                }
                if let Some(remote) = &patch.repo_remote {
                    thread.repo_remote = remote.clone();
                }
                if let Some(branch) = &patch.branch {
                    thread.branch = branch.clone();
                }
                if let Some(snap) = &patch.latest_snapshot_id {
                    thread.latest_snapshot_id = snap.clone();
                }
                if let Some(status) = patch.status {
                    thread.status = status;
                }
                if let Some(tags) = &patch.tags {
                    thread.tags = tags.clone();
                }
                if let Some(meta) = &patch.metadata {
                    thread.metadata = meta.clone();
                }
                thread.updated_at = Utc::now();

                let json_str = serde_json::to_string(&thread).map_err(json_err)?;
                update_object(&tx, &req.account_id, TYPE_AGENT_THREAD, id, &json_str)
                    .map_err(db_err)?;
                cur_seq += 1;
                record_change(&tx, &req.account_id, TYPE_AGENT_THREAD, cur_seq, id, "updated")
                    .map_err(db_err)?;
                updated_map.insert(id.clone(), Some(thread));
            }
        }

        if let Some(destroys) = &req.destroy {
            for id in destroys {
                if mark_deleted(&tx, &req.account_id, TYPE_AGENT_THREAD, id).map_err(db_err)? {
                    cur_seq += 1;
                    record_change(&tx, &req.account_id, TYPE_AGENT_THREAD, cur_seq, id, "destroyed")
                        .map_err(db_err)?;
                    destroyed_list.push(id.clone());
                } else {
                    not_destroyed.insert(
                        id.clone(),
                        SetError::new(SetErrorType::NotFound, format!("AgentThread '{id}' not found")),
                    );
                }
            }
        }

        if cur_seq != old_seq {
            set_state_seq(&tx, &req.account_id, TYPE_AGENT_THREAD, cur_seq).map_err(db_err)?;
        }
        tx.commit().map_err(db_err)?;

        let new_state = format_state(cur_seq);
        Ok((
            build_set_response(
                req.account_id.clone(),
                old_state,
                new_state,
                created_map,
                updated_map,
                destroyed_list,
                not_created,
                not_updated,
                not_destroyed,
            ),
            created_id_pairs,
        ))
    }

    pub fn query_threads(
        &self,
        req: &QueryRequest<AgentThreadFilter>,
    ) -> Result<QueryResponse, MethodError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let current_seq =
            get_state_seq(&conn, &req.account_id, TYPE_AGENT_THREAD).map_err(db_err)?;
        let mut items: Vec<AgentThread> =
            load_all_objects(&conn, &req.account_id, TYPE_AGENT_THREAD, None).map_err(db_err)?;

        if let Some(f) = &req.filter {
            items.retain(|t| {
                if let Some(status) = f.status {
                    if t.status != status {
                        return false;
                    }
                }
                if let Some(ade) = &f.source_ade {
                    if &t.source_ade != ade {
                        return false;
                    }
                }
                if let Some(fp) = &f.repo_fingerprint {
                    if t.repo_fingerprint.as_deref() != Some(fp.as_str()) {
                        return false;
                    }
                }
                if let Some(remote) = &f.repo_remote {
                    if t.repo_remote.as_deref() != Some(remote.as_str()) {
                        return false;
                    }
                }
                if let Some(branch) = &f.branch {
                    if t.branch.as_deref() != Some(branch.as_str()) {
                        return false;
                    }
                }
                if let Some(tag) = &f.tag {
                    if !t.tags.iter().any(|x| x == tag) {
                        return false;
                    }
                }
                if let Some(text) = &f.text {
                    let needle = text.to_lowercase();
                    let matches_title = t.title.to_lowercase().contains(&needle);
                    let matches_tag = t.tags.iter().any(|x| x.to_lowercase().contains(&needle));
                    if !matches_title && !matches_tag {
                        return false;
                    }
                }
                if let Some(after) = f.updated_after {
                    if t.updated_at < after {
                        return false;
                    }
                }
                if let Some(before) = f.updated_before {
                    if t.updated_at > before {
                        return false;
                    }
                }
                true
            });
        }

        let comparators = req.sort.clone().unwrap_or_else(|| {
            vec![Comparator {
                property: "updatedAt".to_string(),
                is_ascending: false,
                collation: None,
            }]
        });
        items.sort_by(|a, b| compare_threads(a, b, &comparators));

        let ids: Vec<String> = items.into_iter().map(|t| t.id).collect();
        paginate_query(req, format_state(current_seq), ids)
    }

    // ------------------------------------------------------------------------
    // AgentTurn/set & AgentTurn/query
    // ------------------------------------------------------------------------

    pub fn set_turns(
        &self,
        req: &SetRequest<AgentTurnCreate>,
    ) -> Result<(SetResponse<AgentTurn>, BTreeMap<String, String>), MethodError> {
        let mut conn = self.conn.lock().map_err(lock_err)?;
        let tx = conn.transaction().map_err(db_err)?;

        let old_seq = get_state_seq(&tx, &req.account_id, TYPE_AGENT_TURN).map_err(db_err)?;
        let old_state = format_state(old_seq);
        check_if_in_state(req.if_in_state.as_deref(), &old_state)?;

        let mut cur_seq = old_seq;
        let mut created_map = BTreeMap::new();
        let updated_map: BTreeMap<String, Option<AgentTurn>> = BTreeMap::new();
        let mut destroyed_list = Vec::new();
        let mut not_created = BTreeMap::new();
        let mut not_updated = BTreeMap::new();
        let mut not_destroyed = BTreeMap::new();
        let mut created_id_pairs = BTreeMap::new();

        if let Some(creates) = &req.create {
            for (cid, input) in creates {
                if input.thread_id.trim().is_empty() || input.source_ade.trim().is_empty() {
                    not_created.insert(
                        cid.clone(),
                        SetError::invalid_properties(
                            "threadId and sourceAde must be non-empty",
                            vec!["threadId".to_string(), "sourceAde".to_string()],
                        ),
                    );
                    continue;
                }

                let turn_seq = match input.seq {
                    Some(s) => s,
                    None => next_turn_seq(&tx, &req.account_id, &input.thread_id).map_err(db_err)?,
                };

                let id = format!("trn_{}", Uuid::now_v7().simple());
                let turn = AgentTurn {
                    id: id.clone(),
                    thread_id: input.thread_id.clone(),
                    seq: turn_seq,
                    role: input.role,
                    content_parts: input.content_parts.clone(),
                    tool_calls: input.tool_calls.clone(),
                    tool_results: input.tool_results.clone(),
                    snapshot_id: input.snapshot_id.clone(),
                    source_ade: input.source_ade.clone(),
                    device_id: input.device_id.clone(),
                    model: input.model.clone(),
                    token_usage: input.token_usage.clone(),
                    created_at: input.created_at.unwrap_or_else(Utc::now),
                };
                let json_str = serde_json::to_string(&turn).map_err(json_err)?;
                insert_object(
                    &tx,
                    &req.account_id,
                    TYPE_AGENT_TURN,
                    &id,
                    Some(&turn.thread_id),
                    Some(turn.seq as i64),
                    &json_str,
                )
                .map_err(db_err)?;
                cur_seq += 1;
                record_change(&tx, &req.account_id, TYPE_AGENT_TURN, cur_seq, &id, "created")
                    .map_err(db_err)?;
                created_id_pairs.insert(cid.clone(), id);
                created_map.insert(cid.clone(), turn);
            }
        }

        // AgentTurn objects are immutable (append-only).
        if let Some(updates) = &req.update {
            for id in updates.keys() {
                not_updated.insert(
                    id.clone(),
                    SetError::new(
                        SetErrorType::Forbidden,
                        "AgentTurn objects are immutable and cannot be updated",
                    ),
                );
            }
        }

        if let Some(destroys) = &req.destroy {
            for id in destroys {
                if mark_deleted(&tx, &req.account_id, TYPE_AGENT_TURN, id).map_err(db_err)? {
                    cur_seq += 1;
                    record_change(&tx, &req.account_id, TYPE_AGENT_TURN, cur_seq, id, "destroyed")
                        .map_err(db_err)?;
                    destroyed_list.push(id.clone());
                } else {
                    not_destroyed.insert(
                        id.clone(),
                        SetError::new(SetErrorType::NotFound, format!("AgentTurn '{id}' not found")),
                    );
                }
            }
        }

        if cur_seq != old_seq {
            set_state_seq(&tx, &req.account_id, TYPE_AGENT_TURN, cur_seq).map_err(db_err)?;
        }
        tx.commit().map_err(db_err)?;

        let new_state = format_state(cur_seq);
        Ok((
            build_set_response(
                req.account_id.clone(),
                old_state,
                new_state,
                created_map,
                updated_map,
                destroyed_list,
                not_created,
                not_updated,
                not_destroyed,
            ),
            created_id_pairs,
        ))
    }

    pub fn query_turns(
        &self,
        req: &QueryRequest<AgentTurnFilter>,
    ) -> Result<QueryResponse, MethodError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let current_seq = get_state_seq(&conn, &req.account_id, TYPE_AGENT_TURN).map_err(db_err)?;
        let thread_hint = req.filter.as_ref().and_then(|f| f.thread_id.as_deref());
        let mut items: Vec<AgentTurn> =
            load_all_objects(&conn, &req.account_id, TYPE_AGENT_TURN, thread_hint)
                .map_err(db_err)?;

        if let Some(f) = &req.filter {
            items.retain(|t| {
                if let Some(tid) = &f.thread_id {
                    if &t.thread_id != tid {
                        return false;
                    }
                }
                if let Some(role) = f.role {
                    if t.role != role {
                        return false;
                    }
                }
                if let Some(ade) = &f.source_ade {
                    if &t.source_ade != ade {
                        return false;
                    }
                }
                if let Some(model) = &f.model {
                    if t.model.as_deref() != Some(model.as_str()) {
                        return false;
                    }
                }
                if let Some(min) = f.min_seq {
                    if t.seq < min {
                        return false;
                    }
                }
                if let Some(max) = f.max_seq {
                    if t.seq > max {
                        return false;
                    }
                }
                if let Some(has_snap) = f.has_snapshot {
                    if t.snapshot_id.is_some() != has_snap {
                        return false;
                    }
                }
                true
            });
        }

        let comparators = req.sort.clone().unwrap_or_else(|| {
            vec![
                Comparator {
                    property: "seq".to_string(),
                    is_ascending: true,
                    collation: None,
                },
                Comparator {
                    property: "createdAt".to_string(),
                    is_ascending: true,
                    collation: None,
                },
            ]
        });
        items.sort_by(|a, b| compare_turns(a, b, &comparators));

        let ids: Vec<String> = items.into_iter().map(|t| t.id).collect();
        paginate_query(req, format_state(current_seq), ids)
    }

    // ------------------------------------------------------------------------
    // WorkspaceSnapshot/set & WorkspaceSnapshot/query
    // ------------------------------------------------------------------------

    pub fn set_snapshots(
        &self,
        req: &SetRequest<WorkspaceSnapshotCreate>,
    ) -> Result<(SetResponse<WorkspaceSnapshot>, BTreeMap<String, String>), MethodError> {
        let mut conn = self.conn.lock().map_err(lock_err)?;
        let tx = conn.transaction().map_err(db_err)?;

        let old_seq =
            get_state_seq(&tx, &req.account_id, TYPE_WORKSPACE_SNAPSHOT).map_err(db_err)?;
        let old_state = format_state(old_seq);
        check_if_in_state(req.if_in_state.as_deref(), &old_state)?;

        let mut cur_seq = old_seq;
        let mut created_map = BTreeMap::new();
        let updated_map: BTreeMap<String, Option<WorkspaceSnapshot>> = BTreeMap::new();
        let mut destroyed_list = Vec::new();
        let mut not_created = BTreeMap::new();
        let mut not_updated = BTreeMap::new();
        let mut not_destroyed = BTreeMap::new();
        let mut created_id_pairs = BTreeMap::new();

        if let Some(creates) = &req.create {
            for (cid, input) in creates {
                if input.thread_id.trim().is_empty()
                    || input.base_commit_sha.trim().is_empty()
                    || input.tree_sha.trim().is_empty()
                    || input.captured_by_ade.trim().is_empty()
                {
                    not_created.insert(
                        cid.clone(),
                        SetError::invalid_properties(
                            "threadId, baseCommitSha, treeSha, and capturedByAde must be non-empty",
                            vec![
                                "threadId".to_string(),
                                "baseCommitSha".to_string(),
                                "treeSha".to_string(),
                                "capturedByAde".to_string(),
                            ],
                        ),
                    );
                    continue;
                }

                let id = format!("snap_{}", Uuid::now_v7().simple());
                let snap = WorkspaceSnapshot {
                    id: id.clone(),
                    thread_id: input.thread_id.clone(),
                    parent_snapshot_id: input.parent_snapshot_id.clone(),
                    base_commit_sha: input.base_commit_sha.clone(),
                    tree_sha: input.tree_sha.clone(),
                    bundle_blob_id: input.bundle_blob_id.clone(),
                    patch_blob_id: input.patch_blob_id.clone(),
                    changed_files: input.changed_files.clone(),
                    captured_by_ade: input.captured_by_ade.clone(),
                    device_id: input.device_id.clone(),
                    encryption: input.encryption.clone(),
                    created_at: Utc::now(),
                };
                let json_str = serde_json::to_string(&snap).map_err(json_err)?;
                insert_object(
                    &tx,
                    &req.account_id,
                    TYPE_WORKSPACE_SNAPSHOT,
                    &id,
                    Some(&snap.thread_id),
                    None,
                    &json_str,
                )
                .map_err(db_err)?;
                cur_seq += 1;
                record_change(
                    &tx,
                    &req.account_id,
                    TYPE_WORKSPACE_SNAPSHOT,
                    cur_seq,
                    &id,
                    "created",
                )
                .map_err(db_err)?;
                created_id_pairs.insert(cid.clone(), id);
                created_map.insert(cid.clone(), snap);
            }
        }

        // WorkspaceSnapshot DAG nodes are immutable.
        if let Some(updates) = &req.update {
            for id in updates.keys() {
                not_updated.insert(
                    id.clone(),
                    SetError::new(
                        SetErrorType::Forbidden,
                        "WorkspaceSnapshot DAG nodes are immutable and cannot be updated",
                    ),
                );
            }
        }

        if let Some(destroys) = &req.destroy {
            for id in destroys {
                if mark_deleted(&tx, &req.account_id, TYPE_WORKSPACE_SNAPSHOT, id)
                    .map_err(db_err)?
                {
                    cur_seq += 1;
                    record_change(
                        &tx,
                        &req.account_id,
                        TYPE_WORKSPACE_SNAPSHOT,
                        cur_seq,
                        id,
                        "destroyed",
                    )
                    .map_err(db_err)?;
                    destroyed_list.push(id.clone());
                } else {
                    not_destroyed.insert(
                        id.clone(),
                        SetError::new(
                            SetErrorType::NotFound,
                            format!("WorkspaceSnapshot '{id}' not found"),
                        ),
                    );
                }
            }
        }

        if cur_seq != old_seq {
            set_state_seq(&tx, &req.account_id, TYPE_WORKSPACE_SNAPSHOT, cur_seq)
                .map_err(db_err)?;
        }
        tx.commit().map_err(db_err)?;

        let new_state = format_state(cur_seq);
        Ok((
            build_set_response(
                req.account_id.clone(),
                old_state,
                new_state,
                created_map,
                updated_map,
                destroyed_list,
                not_created,
                not_updated,
                not_destroyed,
            ),
            created_id_pairs,
        ))
    }

    pub fn query_snapshots(
        &self,
        req: &QueryRequest<WorkspaceSnapshotFilter>,
    ) -> Result<QueryResponse, MethodError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let current_seq =
            get_state_seq(&conn, &req.account_id, TYPE_WORKSPACE_SNAPSHOT).map_err(db_err)?;
        let thread_hint = req.filter.as_ref().and_then(|f| f.thread_id.as_deref());
        let mut items: Vec<WorkspaceSnapshot> =
            load_all_objects(&conn, &req.account_id, TYPE_WORKSPACE_SNAPSHOT, thread_hint)
                .map_err(db_err)?;

        if let Some(f) = &req.filter {
            items.retain(|s| {
                if let Some(tid) = &f.thread_id {
                    if &s.thread_id != tid {
                        return false;
                    }
                }
                if let Some(pid) = &f.parent_snapshot_id {
                    if s.parent_snapshot_id.as_deref() != Some(pid.as_str()) {
                        return false;
                    }
                }
                if let Some(base) = &f.base_commit_sha {
                    if &s.base_commit_sha != base {
                        return false;
                    }
                }
                if let Some(ade) = &f.captured_by_ade {
                    if &s.captured_by_ade != ade {
                        return false;
                    }
                }
                true
            });
        }

        let comparators = req.sort.clone().unwrap_or_else(|| {
            vec![Comparator {
                property: "createdAt".to_string(),
                is_ascending: false,
                collation: None,
            }]
        });
        items.sort_by(|a, b| compare_snapshots(a, b, &comparators));

        let ids: Vec<String> = items.into_iter().map(|s| s.id).collect();
        paginate_query(req, format_state(current_seq), ids)
    }

    // ------------------------------------------------------------------------
    // MemoryEntry/set & MemoryEntry/query
    // ------------------------------------------------------------------------

    pub fn set_memories(
        &self,
        req: &SetRequest<MemoryEntryCreate, MemoryEntryPatch>,
    ) -> Result<(SetResponse<MemoryEntry>, BTreeMap<String, String>), MethodError> {
        let mut conn = self.conn.lock().map_err(lock_err)?;
        let tx = conn.transaction().map_err(db_err)?;

        let old_seq = get_state_seq(&tx, &req.account_id, TYPE_MEMORY_ENTRY).map_err(db_err)?;
        let old_state = format_state(old_seq);
        check_if_in_state(req.if_in_state.as_deref(), &old_state)?;

        let mut cur_seq = old_seq;
        let mut created_map = BTreeMap::new();
        let mut updated_map: BTreeMap<String, Option<MemoryEntry>> = BTreeMap::new();
        let mut destroyed_list = Vec::new();
        let mut not_created = BTreeMap::new();
        let mut not_updated = BTreeMap::new();
        let mut not_destroyed = BTreeMap::new();
        let mut created_id_pairs = BTreeMap::new();

        if let Some(creates) = &req.create {
            for (cid, input) in creates {
                if input.namespace.trim().is_empty() || input.key.trim().is_empty() {
                    not_created.insert(
                        cid.clone(),
                        SetError::invalid_properties(
                            "namespace and key must be non-empty",
                            vec!["namespace".to_string(), "key".to_string()],
                        ),
                    );
                    continue;
                }
                let now = Utc::now();
                let id = format!("mem_{}", Uuid::now_v7().simple());
                let entry = MemoryEntry {
                    id: id.clone(),
                    scope: input.scope,
                    namespace: input.namespace.clone(),
                    key: input.key.clone(),
                    content: input.content.clone(),
                    tags: input.tags.clone(),
                    provenance_thread_id: input.provenance_thread_id.clone(),
                    superseded_by_id: input.superseded_by_id.clone(),
                    created_at: now,
                    updated_at: now,
                };
                let json_str = serde_json::to_string(&entry).map_err(json_err)?;
                insert_object(&tx, &req.account_id, TYPE_MEMORY_ENTRY, &id, None, None, &json_str)
                    .map_err(db_err)?;
                cur_seq += 1;
                record_change(&tx, &req.account_id, TYPE_MEMORY_ENTRY, cur_seq, &id, "created")
                    .map_err(db_err)?;
                created_id_pairs.insert(cid.clone(), id);
                created_map.insert(cid.clone(), entry);
            }
        }

        if let Some(updates) = &req.update {
            for (id, patch) in updates {
                let existing =
                    load_object::<MemoryEntry>(&tx, &req.account_id, TYPE_MEMORY_ENTRY, id)
                        .map_err(db_err)?;
                let Some(mut entry) = existing else {
                    not_updated.insert(
                        id.clone(),
                        SetError::new(SetErrorType::NotFound, format!("MemoryEntry '{id}' not found")),
                    );
                    continue;
                };

                if let Some(scope) = patch.scope {
                    entry.scope = scope;
                }
                if let Some(ns) = &patch.namespace {
                    entry.namespace = ns.clone();
                }
                if let Some(key) = &patch.key {
                    entry.key = key.clone();
                }
                if let Some(content) = &patch.content {
                    entry.content = content.clone();
                }
                if let Some(tags) = &patch.tags {
                    entry.tags = tags.clone();
                }
                if let Some(prov) = &patch.provenance_thread_id {
                    entry.provenance_thread_id = prov.clone();
                }
                if let Some(sup) = &patch.superseded_by_id {
                    // Resolve intra-call creation ID reference like "#m2" if created earlier in the same /set!
                    entry.superseded_by_id = sup.as_ref().map(|s| {
                        s.strip_prefix('#')
                            .and_then(|cid| created_id_pairs.get(cid))
                            .cloned()
                            .unwrap_or_else(|| s.clone())
                    });
                }
                entry.updated_at = Utc::now();

                let json_str = serde_json::to_string(&entry).map_err(json_err)?;
                update_object(&tx, &req.account_id, TYPE_MEMORY_ENTRY, id, &json_str)
                    .map_err(db_err)?;
                cur_seq += 1;
                record_change(&tx, &req.account_id, TYPE_MEMORY_ENTRY, cur_seq, id, "updated")
                    .map_err(db_err)?;
                updated_map.insert(id.clone(), Some(entry));
            }
        }

        if let Some(destroys) = &req.destroy {
            for id in destroys {
                if mark_deleted(&tx, &req.account_id, TYPE_MEMORY_ENTRY, id).map_err(db_err)? {
                    cur_seq += 1;
                    record_change(&tx, &req.account_id, TYPE_MEMORY_ENTRY, cur_seq, id, "destroyed")
                        .map_err(db_err)?;
                    destroyed_list.push(id.clone());
                } else {
                    not_destroyed.insert(
                        id.clone(),
                        SetError::new(SetErrorType::NotFound, format!("MemoryEntry '{id}' not found")),
                    );
                }
            }
        }

        if cur_seq != old_seq {
            set_state_seq(&tx, &req.account_id, TYPE_MEMORY_ENTRY, cur_seq).map_err(db_err)?;
        }
        tx.commit().map_err(db_err)?;

        let new_state = format_state(cur_seq);
        Ok((
            build_set_response(
                req.account_id.clone(),
                old_state,
                new_state,
                created_map,
                updated_map,
                destroyed_list,
                not_created,
                not_updated,
                not_destroyed,
            ),
            created_id_pairs,
        ))
    }

    pub fn query_memories(
        &self,
        req: &QueryRequest<MemoryEntryFilter>,
    ) -> Result<QueryResponse, MethodError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let current_seq =
            get_state_seq(&conn, &req.account_id, TYPE_MEMORY_ENTRY).map_err(db_err)?;
        let mut items: Vec<MemoryEntry> =
            load_all_objects(&conn, &req.account_id, TYPE_MEMORY_ENTRY, None).map_err(db_err)?;

        if let Some(f) = &req.filter {
            items.retain(|m| {
                if let Some(scope) = f.scope {
                    if m.scope != scope {
                        return false;
                    }
                }
                if let Some(ns) = &f.namespace {
                    if &m.namespace != ns {
                        return false;
                    }
                }
                if let Some(key) = &f.key {
                    if &m.key != key {
                        return false;
                    }
                }
                if let Some(tag) = &f.tag {
                    if !m.tags.iter().any(|x| x == tag) {
                        return false;
                    }
                }
                if let Some(text) = &f.text {
                    let needle = text.to_lowercase();
                    let found = m.key.to_lowercase().contains(&needle)
                        || m.namespace.to_lowercase().contains(&needle)
                        || m.content.to_lowercase().contains(&needle)
                        || m.tags.iter().any(|x| x.to_lowercase().contains(&needle));
                    if !found {
                        return false;
                    }
                }
                if let Some(prov) = &f.provenance_thread_id {
                    if m.provenance_thread_id.as_deref() != Some(prov.as_str()) {
                        return false;
                    }
                }
                if f.include_superseded == Some(false) && m.superseded_by_id.is_some() {
                    return false;
                }
                true
            });
        }

        let comparators = req.sort.clone().unwrap_or_else(|| {
            vec![Comparator {
                property: "updatedAt".to_string(),
                is_ascending: false,
                collation: None,
            }]
        });
        items.sort_by(|a, b| compare_memories(a, b, &comparators));

        let ids: Vec<String> = items.into_iter().map(|m| m.id).collect();
        paginate_query(req, format_state(current_seq), ids)
    }
}

// ============================================================================
// Internal SQLite & Sorting Helpers
// ============================================================================

fn check_if_in_state(expected: Option<&str>, actual: &str) -> Result<(), MethodError> {
    if let Some(if_in_state) = expected {
        if if_in_state != actual {
            return Err(MethodError::new(
                ErrorType::StateMismatch,
                format!("expected state '{if_in_state}', current state is '{actual}'"),
            ));
        }
    }
    Ok(())
}

fn get_state_seq(
    conn: &Connection,
    account_id: &str,
    type_name: &str,
) -> Result<u64, rusqlite::Error> {
    let seq: Option<i64> = conn
        .query_row(
            "SELECT state_seq FROM type_states WHERE account_id = ?1 AND type_name = ?2",
            params![account_id, type_name],
            |r| r.get(0),
        )
        .optional()?;
    Ok(seq.unwrap_or(0) as u64)
}

fn set_state_seq(
    conn: &Connection,
    account_id: &str,
    type_name: &str,
    seq: u64,
) -> Result<(), rusqlite::Error> {
    conn.execute(
        "INSERT INTO type_states (account_id, type_name, state_seq)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(account_id, type_name) DO UPDATE SET state_seq = excluded.state_seq",
        params![account_id, type_name, seq as i64],
    )?;
    Ok(())
}

fn record_change(
    conn: &Connection,
    account_id: &str,
    type_name: &str,
    state_seq: u64,
    object_id: &str,
    change_kind: &str,
) -> Result<(), rusqlite::Error> {
    conn.execute(
        "INSERT INTO change_log (account_id, type_name, state_seq, object_id, change_kind)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![account_id, type_name, state_seq as i64, object_id, change_kind],
    )?;
    Ok(())
}

fn insert_object(
    conn: &Connection,
    account_id: &str,
    type_name: &str,
    id: &str,
    thread_id: Option<&str>,
    seq: Option<i64>,
    data_json: &str,
) -> Result<(), rusqlite::Error> {
    conn.execute(
        "INSERT INTO objects (account_id, type_name, id, thread_id, seq, data_json, deleted)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)",
        params![account_id, type_name, id, thread_id, seq, data_json],
    )?;
    Ok(())
}

fn update_object(
    conn: &Connection,
    account_id: &str,
    type_name: &str,
    id: &str,
    data_json: &str,
) -> Result<(), rusqlite::Error> {
    conn.execute(
        "UPDATE objects SET data_json = ?1
         WHERE account_id = ?2 AND type_name = ?3 AND id = ?4 AND deleted = 0",
        params![data_json, account_id, type_name, id],
    )?;
    Ok(())
}

fn mark_deleted(
    conn: &Connection,
    account_id: &str,
    type_name: &str,
    id: &str,
) -> Result<bool, rusqlite::Error> {
    let changed = conn.execute(
        "UPDATE objects SET deleted = 1
         WHERE account_id = ?1 AND type_name = ?2 AND id = ?3 AND deleted = 0",
        params![account_id, type_name, id],
    )?;
    Ok(changed > 0)
}

fn load_object<T: for<'de> serde::Deserialize<'de>>(
    conn: &Connection,
    account_id: &str,
    type_name: &str,
    id: &str,
) -> Result<Option<T>, rusqlite::Error> {
    let json_opt: Option<String> = conn
        .query_row(
            "SELECT data_json FROM objects
             WHERE account_id = ?1 AND type_name = ?2 AND id = ?3 AND deleted = 0",
            params![account_id, type_name, id],
            |r| r.get(0),
        )
        .optional()?;
    match json_opt {
        Some(s) => serde_json::from_str(&s)
            .map(Some)
            .map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))),
        None => Ok(None),
    }
}

fn load_all_objects<T: for<'de> serde::Deserialize<'de>>(
    conn: &Connection,
    account_id: &str,
    type_name: &str,
    thread_id_hint: Option<&str>,
) -> Result<Vec<T>, rusqlite::Error> {
    let mut out = Vec::new();
    if let Some(tid) = thread_id_hint {
        let mut stmt = conn.prepare(
            "SELECT data_json FROM objects
             WHERE account_id = ?1 AND type_name = ?2 AND thread_id = ?3 AND deleted = 0",
        )?;
        let rows = stmt.query_map(params![account_id, type_name, tid], |r| {
            r.get::<_, String>(0)
        })?;
        for r in rows {
            let s = r?;
            let item: T = serde_json::from_str(&s).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
            })?;
            out.push(item);
        }
    } else {
        let mut stmt = conn.prepare(
            "SELECT data_json FROM objects
             WHERE account_id = ?1 AND type_name = ?2 AND deleted = 0",
        )?;
        let rows = stmt.query_map(params![account_id, type_name], |r| {
            r.get::<_, String>(0)
        })?;
        for r in rows {
            let s = r?;
            let item: T = serde_json::from_str(&s).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
            })?;
            out.push(item);
        }
    }
    Ok(out)
}

fn next_turn_seq(
    conn: &Connection,
    account_id: &str,
    thread_id: &str,
) -> Result<u64, rusqlite::Error> {
    let max_seq: Option<i64> = conn.query_row(
        "SELECT MAX(seq) FROM objects
         WHERE account_id = ?1 AND type_name = ?2 AND thread_id = ?3 AND deleted = 0",
        params![account_id, TYPE_AGENT_TURN, thread_id],
        |r| r.get(0),
    )?;
    Ok(max_seq.map(|v| (v + 1) as u64).unwrap_or(1))
}

#[allow(clippy::too_many_arguments)]
fn build_set_response<T>(
    account_id: String,
    old_state: String,
    new_state: String,
    created: BTreeMap<String, T>,
    updated: BTreeMap<String, Option<T>>,
    destroyed: Vec<String>,
    not_created: BTreeMap<String, SetError>,
    not_updated: BTreeMap<String, SetError>,
    not_destroyed: BTreeMap<String, SetError>,
) -> SetResponse<T> {
    SetResponse {
        account_id,
        old_state,
        new_state,
        created: (!created.is_empty()).then_some(created),
        updated: (!updated.is_empty()).then_some(updated),
        destroyed: (!destroyed.is_empty()).then_some(destroyed),
        not_created: (!not_created.is_empty()).then_some(not_created),
        not_updated: (!not_updated.is_empty()).then_some(not_updated),
        not_destroyed: (!not_destroyed.is_empty()).then_some(not_destroyed),
    }
}

fn paginate_query<F>(
    req: &QueryRequest<F>,
    query_state: String,
    all_ids: Vec<String>,
) -> Result<QueryResponse, MethodError> {
    let total_count = all_ids.len();

    let start_pos: usize = if let Some(anchor) = &req.anchor {
        let idx = all_ids
            .iter()
            .position(|id| id == anchor)
            .ok_or_else(|| {
                MethodError::new(
                    ErrorType::AnchorNotFound,
                    format!("anchor '{anchor}' not found in query results"),
                )
            })?;
        let offset = req.anchor_offset.unwrap_or(0);
        (idx as i64 + offset).max(0) as usize
    } else {
        let pos = req.position.unwrap_or(0);
        if pos < 0 {
            (total_count as i64 + pos).max(0) as usize
        } else {
            pos as usize
        }
    };

    let sliced: Vec<String> = if start_pos >= total_count {
        Vec::new()
    } else if let Some(limit) = req.limit {
        all_ids
            .into_iter()
            .skip(start_pos)
            .take(limit as usize)
            .collect()
    } else {
        all_ids.into_iter().skip(start_pos).collect()
    };

    Ok(QueryResponse {
        account_id: req.account_id.clone(),
        query_state,
        can_calculate_changes: false,
        position: start_pos as u64,
        ids: sliced,
        total: (req.calculate_total == Some(true)).then_some(total_count as u64),
    })
}

fn apply_dir(ord: Ordering, is_ascending: bool) -> Ordering {
    if is_ascending {
        ord
    } else {
        ord.reverse()
    }
}

fn compare_threads(a: &AgentThread, b: &AgentThread, comps: &[Comparator]) -> Ordering {
    for c in comps {
        let ord = match c.property.as_str() {
            "updatedAt" => a.updated_at.cmp(&b.updated_at),
            "createdAt" => a.created_at.cmp(&b.created_at),
            "title" => a.title.to_lowercase().cmp(&b.title.to_lowercase()),
            "sourceAde" => a.source_ade.cmp(&b.source_ade),
            "status" => a.status.as_str().cmp(b.status.as_str()),
            "id" => a.id.cmp(&b.id),
            _ => Ordering::Equal,
        };
        let directed = apply_dir(ord, c.is_ascending);
        if directed != Ordering::Equal {
            return directed;
        }
    }
    a.id.cmp(&b.id)
}

fn compare_turns(a: &AgentTurn, b: &AgentTurn, comps: &[Comparator]) -> Ordering {
    for c in comps {
        let ord = match c.property.as_str() {
            "seq" => a.seq.cmp(&b.seq),
            "createdAt" => a.created_at.cmp(&b.created_at),
            "role" => a.role.as_str().cmp(b.role.as_str()),
            "sourceAde" => a.source_ade.cmp(&b.source_ade),
            "id" => a.id.cmp(&b.id),
            _ => Ordering::Equal,
        };
        let directed = apply_dir(ord, c.is_ascending);
        if directed != Ordering::Equal {
            return directed;
        }
    }
    a.id.cmp(&b.id)
}

fn compare_snapshots(
    a: &WorkspaceSnapshot,
    b: &WorkspaceSnapshot,
    comps: &[Comparator],
) -> Ordering {
    for c in comps {
        let ord = match c.property.as_str() {
            "createdAt" => a.created_at.cmp(&b.created_at),
            "capturedByAde" => a.captured_by_ade.cmp(&b.captured_by_ade),
            "id" => a.id.cmp(&b.id),
            _ => Ordering::Equal,
        };
        let directed = apply_dir(ord, c.is_ascending);
        if directed != Ordering::Equal {
            return directed;
        }
    }
    a.id.cmp(&b.id)
}

fn compare_memories(a: &MemoryEntry, b: &MemoryEntry, comps: &[Comparator]) -> Ordering {
    for c in comps {
        let ord = match c.property.as_str() {
            "updatedAt" => a.updated_at.cmp(&b.updated_at),
            "createdAt" => a.created_at.cmp(&b.created_at),
            "scope" => a.scope.as_str().cmp(b.scope.as_str()),
            "namespace" => a.namespace.cmp(&b.namespace),
            "key" => a.key.cmp(&b.key),
            "id" => a.id.cmp(&b.id),
            _ => Ordering::Equal,
        };
        let directed = apply_dir(ord, c.is_ascending);
        if directed != Ordering::Equal {
            return directed;
        }
    }
    a.id.cmp(&b.id)
}

fn lock_err<E: std::fmt::Display>(e: E) -> MethodError {
    MethodError::new(ErrorType::ServerFail, format!("database lock poisoned: {e}"))
}

fn db_err(e: rusqlite::Error) -> MethodError {
    MethodError::new(ErrorType::ServerFail, format!("database error: {e}"))
}

fn json_err(e: serde_json::Error) -> MethodError {
    MethodError::new(ErrorType::ServerFail, format!("JSON codec error: {e}"))
}
