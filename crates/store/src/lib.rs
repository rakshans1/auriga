//! SQLite store (WAL): sessions, turns, the append-only event log, requests, accounts.
//!
//! Synchronous and small; callers serialise access (one connection behind a mutex).
//! `events` is the normalised stream exactly as clients receive it: `seq` is per session and
//! gap-free, `cursor` is the global rowid and strictly increasing.

mod imports;

pub use imports::ImportRecord;

use auriga_protocol::rpc::{Account, SessionListParams};
use auriga_protocol::*;
use rusqlite::{Connection, OptionalExtension, params};
use std::path::Path;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[source] rusqlite::Error),
    #[error("Codex thread already belongs to another session")]
    NativeOwned,
    #[error("strict sessions require a bound Codex thread")]
    InvalidBinding,
    #[error("invalid or stale Codex history commitment")]
    InvalidHistory,
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("not found: {0}")]
    NotFound(String),
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        match error {
            rusqlite::Error::SqliteFailure(_, Some(ref message)) if message == "native_owned" => {
                Self::NativeOwned
            }
            other => Self::Sqlite(other),
        }
    }
}

pub type Result<T> = std::result::Result<T, StoreError>;

const SCHEMA_VERSION: i64 = 1;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    provider TEXT NOT NULL,
    account TEXT NOT NULL,
    native_id TEXT,
    cwd TEXT NOT NULL,
    model TEXT,
    effort TEXT,
    policy TEXT NOT NULL,
    labels TEXT NOT NULL,
    env TEXT,
    strict_resume INTEGER NOT NULL DEFAULT 0,
    home TEXT,
    path TEXT,
    expected_turn_count INTEGER,
    expected_last_turn_id TEXT,
    source_policy TEXT,
    history_commitment TEXT,
    state TEXT NOT NULL,
    limited TEXT,
    title TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS import_operations (
    id TEXT PRIMARY KEY NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending', 'cancelled', 'failed', 'committed')),
    request TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    session_id TEXT UNIQUE REFERENCES sessions(id) DEFERRABLE INITIALLY DEFERRED,
    CHECK((status = 'committed') = (session_id IS NOT NULL)),
    CHECK(request IS NOT NULL OR status = 'cancelled')
);
CREATE TABLE IF NOT EXISTS turns (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    input TEXT NOT NULL,
    status TEXT NOT NULL,
    failure TEXT,
    created_at TEXT NOT NULL,
    ended_at TEXT
);
CREATE INDEX IF NOT EXISTS turns_session ON turns(session_id);
CREATE TABLE IF NOT EXISTS events (
    cursor INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    turn_id TEXT,
    type TEXT NOT NULL,
    item_kind TEXT,
    at TEXT NOT NULL,
    body TEXT NOT NULL,
    UNIQUE(session_id, seq)
);
CREATE INDEX IF NOT EXISTS events_kind ON events(item_kind) WHERE item_kind IS NOT NULL;
CREATE TABLE IF NOT EXISTS requests (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    turn_id TEXT,
    native_key TEXT NOT NULL,
    generation INTEGER NOT NULL,
    body TEXT NOT NULL,
    state TEXT NOT NULL,
    answered_by TEXT,
    opened_at TEXT NOT NULL,
    answered_at TEXT
);
CREATE INDEX IF NOT EXISTS requests_session ON requests(session_id, state);
CREATE TABLE IF NOT EXISTS accounts (
    provider TEXT NOT NULL,
    id TEXT NOT NULL,
    dir TEXT NOT NULL,
    PRIMARY KEY (provider, id)
);
"#;

/// A request row: the protocol request plus what the runtime needs to route an answer.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredRequest {
    pub request: Request,
    pub session: SessionId,
    pub turn: Option<TurnId>,
    /// The provider's own id for the request (Claude's control request_id).
    pub native_key: String,
    /// The CLI process generation the request belongs to; a request from an older process is stale.
    pub generation: u64,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    /// Open (or create) the store at `path`. The directory is created 0700, the file 0600.
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
            set_mode(dir, 0o700)?;
        }
        let conn = Connection::open(path)?;
        set_mode(path, 0o600)?;
        Self::init(conn)
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(mut conn: Connection) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        // Serialize schema checks and upgrades across connections opening an old database.
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch(SCHEMA)?;
        for (column, definition) in [
            ("env", "TEXT"),
            ("strict_resume", "INTEGER NOT NULL DEFAULT 0"),
            ("home", "TEXT"),
            ("path", "TEXT"),
            ("expected_turn_count", "INTEGER"),
            ("expected_last_turn_id", "TEXT"),
            ("source_policy", "TEXT"),
            ("history_commitment", "TEXT"),
            ("continued", "INTEGER NOT NULL DEFAULT 0"),
        ] {
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('sessions') WHERE name = ?1)",
                [column],
                |r| r.get(0),
            )?;
            if !exists {
                tx.execute_batch(&format!(
                    "ALTER TABLE sessions ADD COLUMN {column} {definition}"
                ))?;
            }
        }
        // An account alias can point at the same Codex home. Key ownership by thread, even
        // across accounts. Existing non-strict sessions keep their original semantics.
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS active_codex_threads ON sessions(native_id COLLATE NOCASE)
             WHERE provider = 'codex' AND state <> 'ended';
             CREATE TRIGGER IF NOT EXISTS strict_binding BEFORE UPDATE OF native_id, state ON sessions
             WHEN OLD.strict_resume AND (OLD.native_id IS NOT NEW.native_id
                                         OR (OLD.state = 'ended' AND NEW.state <> 'ended'))
             BEGIN SELECT RAISE(ABORT, 'strict session cannot be rebound or reopened'); END;"
        )?;
        // SQLite serializes the conflict check with the write. Check regular sessions too,
        // including late native IDs and reopens, so neither side can bypass an active claim.
        for (name, action) in [
            ("insert", "INSERT"),
            ("update", "UPDATE OF native_id, state"),
        ] {
            tx.execute_batch(&format!(
                "CREATE TRIGGER IF NOT EXISTS codex_owner_{name} BEFORE {action} ON sessions
                 WHEN NEW.provider = 'codex' AND NEW.state <> 'ended' AND NEW.native_id IS NOT NULL
                   AND EXISTS (SELECT 1 FROM sessions
                               WHERE provider = 'codex' AND state <> 'ended'
                               AND native_id = NEW.native_id COLLATE NOCASE AND id <> NEW.id
                               AND (strict_resume OR NEW.strict_resume))
                 BEGIN SELECT RAISE(ABORT, 'native_owned'); END;"
            ))?;
        }
        tx.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', ?1)",
            params![SCHEMA_VERSION.to_string()],
        )?;
        tx.commit()?;
        Ok(Self { conn })
    }

    // ---- sessions ----

    /// Preflight before contacting Codex. The triggers also check at commit time.
    pub fn native_owned(&self, native_id: &str) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE provider = 'codex' AND state <> 'ended'
                           AND native_id = ?1 COLLATE NOCASE)",
            [native_id],
            |r| r.get(0),
        )?)
    }

    pub fn insert_session(&self, s: &SessionInfo) -> Result<()> {
        // Keyed imports already run under the FULL-sync ownership transaction.
        // Give fresh threads and unkeyed imports the same durability guarantee.
        if s.history_commitment.is_some() && self.conn.is_autocommit() {
            return self.import_write(|| self.insert_session_row(s));
        }
        self.insert_session_row(s)
    }

    fn insert_session_row(&self, s: &SessionInfo) -> Result<()> {
        validate_binding(s)?;
        let source_policy = s.source_policy.as_ref().map(|policy| match policy {
            CodexSourcePolicy::ReadOnlyOnRequest => "read_only_on_request",
        });
        self.conn.execute(
            "INSERT INTO sessions (id, provider, account, native_id, cwd, model, effort, policy, labels, state, limited, title, created_at, updated_at, env,
             strict_resume, home, path, expected_turn_count, expected_last_turn_id, source_policy, history_commitment, continued)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23)",
            params![
                s.id.as_str(),
                s.provider.as_str(),
                s.account.as_str(),
                s.native_id,
                s.cwd,
                s.model,
                s.effort,
                serde_json::to_string(&s.policy)?,
                serde_json::to_string(&s.labels)?,
                s.state.as_str(),
                s.limited.as_ref().map(serde_json::to_string).transpose()?,
                s.title,
                s.created_at,
                s.updated_at,
                (!s.env.is_empty())
                    .then(|| serde_json::to_string(&s.env))
                    .transpose()?,
                s.strict_resume,
                s.home,
                s.path,
                s.expected_turn_count,
                s.expected_last_turn_id,
                source_policy,
                s.history_commitment.as_ref().map(serde_json::to_string).transpose()?,
                s.continued,
            ],
        )?;
        Ok(())
    }

    /// The process of `old` now belongs to `new`. Both rows change or none does, so a daemon that
    /// dies here never leaves two sessions with one process.
    pub fn hand_over(&self, old: &SessionId, new: &SessionInfo) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        self.insert_session_row(new)?;
        self.set_session_state(old, SessionState::Ended, None, &new.created_at)?;
        tx.commit()?;
        Ok(())
    }

    /// Fence a send before contacting Codex, or publish its verified successor.
    /// A stale manager must never overwrite another writer or a released session.
    pub fn update_history(
        &self,
        id: &SessionId,
        expected: &HistoryCommitment,
        next: &HistoryCommitment,
    ) -> Result<()> {
        let valid = if expected.pending {
            !next.pending
                && expected.turn_count.checked_add(1) == Some(next.turn_count)
                && next.rollout_bytes >= expected.rollout_bytes
                && next
                    .interrupted_turn_ids
                    .strip_prefix(expected.interrupted_turn_ids.as_slice())
                    .is_some_and(|added| added.len() <= 1)
        } else {
            next == &HistoryCommitment {
                pending: true,
                ..expected.clone()
            }
        };
        if !valid || !valid_history(next) {
            return Err(StoreError::InvalidHistory);
        }
        self.import_write(|| {
            // Only the last ID can be new. No interruption can refer to the
            // imported prefix, whose turns must all have completed.
            let changed = self.conn.execute(
                "UPDATE sessions SET history_commitment = ?3
                 WHERE id = ?1 AND strict_resume = 1 AND provider = 'codex'
                   AND state <> 'ended' AND history_commitment = ?2
                   AND COALESCE(expected_turn_count, 0) <= ?4
                   AND (expected_last_turn_id IS NULL OR expected_last_turn_id IS NOT ?5)",
                params![
                    id.as_str(),
                    serde_json::to_string(expected)?,
                    serde_json::to_string(next)?,
                    next.turn_count - next.interrupted_turn_ids.len() as u64,
                    next.interrupted_turn_ids.last(),
                ],
            )?;
            if changed != 1 {
                return Err(StoreError::InvalidHistory);
            }
            Ok(())
        })
    }

    pub fn set_session_state(
        &self,
        id: &SessionId,
        state: SessionState,
        limited: Option<&Limited>,
        at: &str,
    ) -> Result<()> {
        let update = || {
            self.conn.execute(
                "UPDATE sessions SET state = ?2, limited = ?3, updated_at = ?4 WHERE id = ?1",
                params![
                    id.as_str(),
                    state.as_str(),
                    limited.map(serde_json::to_string).transpose()?,
                    at
                ],
            )?;
            Ok(())
        };
        if state == SessionState::Ended && self.migration_for_session(id)?.is_some() {
            self.import_write(update)
        } else {
            update()
        }
    }

    /// Model, effort and policy as the next start of the CLI gets them.
    pub fn set_settings(&self, s: &SessionInfo, at: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE sessions SET model = ?2, effort = ?3, policy = ?4, updated_at = ?5 WHERE id = ?1",
            params![
                s.id.as_str(),
                s.model,
                s.effort,
                serde_json::to_string(&s.policy)?,
                at
            ],
        )?;
        Ok(())
    }

    pub fn set_native(&self, id: &SessionId, native_id: &str, model: Option<&str>) -> Result<()> {
        self.conn.execute(
            "UPDATE sessions SET native_id = ?2, model = COALESCE(?3, model) WHERE id = ?1",
            params![id.as_str(), native_id, model],
        )?;
        Ok(())
    }

    /// The open session bound to a native id, if any.
    pub fn open_native(&self, provider: &ProviderId, native_id: &str) -> Result<Option<SessionId>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id FROM sessions WHERE provider = ?1 AND native_id = ?2 COLLATE NOCASE
                 AND state <> 'ended' LIMIT 1",
                params![provider.as_str(), native_id],
                |r| r.get(0),
            )
            .optional()?
            .map(SessionId))
    }

    pub fn clear_native(&self, id: &SessionId) -> Result<()> {
        self.conn.execute(
            "UPDATE sessions SET native_id = NULL WHERE id = ?1",
            params![id.as_str()],
        )?;
        Ok(())
    }

    pub fn set_title_if_empty(&self, id: &SessionId, title: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE sessions SET title = ?2 WHERE id = ?1 AND title IS NULL",
            params![id.as_str(), title],
        )?;
        Ok(())
    }

    pub fn get_session(&self, id: &SessionId) -> Result<Option<SessionInfo>> {
        let sql = format!("{SESSION_SELECT} WHERE s.id = ?1");
        self.conn
            .query_row(&sql, params![id.as_str()], session_from_row)
            .optional()?
            .transpose()
    }

    pub fn list_sessions(&self, f: &SessionListParams) -> Result<Vec<SessionInfo>> {
        let limit = f.limit.unwrap_or(200).min(5000) as i64;
        let sql = format!("{SESSION_SELECT} ORDER BY s.created_at DESC, s.id DESC");
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map([], session_from_row)?;
        let mut out = Vec::new();
        for r in rows {
            let s = r??;
            if let Some(p) = &f.provider
                && &s.provider != p
            {
                continue;
            }
            if !f.states.is_empty() && !f.states.contains(&s.state) {
                continue;
            }
            if !f.labels.iter().all(|(k, v)| s.labels.get(k) == Some(v)) {
                continue;
            }
            out.push(s);
            if out.len() as i64 >= limit {
                break;
            }
        }
        Ok(out)
    }

    /// Ids of sessions in any of `states`.
    pub fn sessions_in_states(&self, states: &[SessionState]) -> Result<Vec<SessionId>> {
        let mut stmt = self.conn.prepare("SELECT id, state FROM sessions")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let mut out = Vec::new();
        for r in rows {
            let (id, st) = r?;
            if SessionState::parse(&st).is_some_and(|s| states.contains(&s)) {
                out.push(SessionId(id));
            }
        }
        Ok(out)
    }

    // ---- turns ----

    pub fn insert_turn(
        &self,
        id: &TurnId,
        session: &SessionId,
        input: &Input,
        status: &str,
        at: &str,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO turns (id, session_id, input, status, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![id.as_str(), session.as_str(), serde_json::to_string(input)?, status, at],
        )?;
        Ok(())
    }

    pub fn set_turn_status(
        &self,
        id: &TurnId,
        status: &str,
        failure: Option<&Failure>,
        ended_at: Option<&str>,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE turns SET status = ?2, failure = ?3, ended_at = COALESCE(?4, ended_at) WHERE id = ?1",
            params![
                id.as_str(),
                status,
                failure.map(serde_json::to_string).transpose()?,
                ended_at
            ],
        )?;
        Ok(())
    }

    /// Turns still `queued` or `running` (after a daemon restart these are orphans).
    pub fn open_turns(&self, session: &SessionId) -> Result<Vec<(TurnId, String)>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, status FROM turns WHERE session_id = ?1 AND status IN ('queued', 'running') ORDER BY created_at",
        )?;
        let rows = stmt.query_map(params![session.as_str()], |r| {
            Ok((TurnId(r.get(0)?), r.get::<_, String>(1)?))
        })?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    // ---- events ----

    /// Append an event; assigns the session's next `seq` and the global `cursor`.
    pub fn append_event(
        &mut self,
        session: &SessionId,
        turn: Option<&TurnId>,
        at: &str,
        body: EventBody,
    ) -> Result<Event> {
        let body_json = serde_json::to_string(&body)?;
        let item_kind = match &body {
            EventBody::ItemStarted { item }
            | EventBody::ItemUpdated { item }
            | EventBody::ItemCompleted { item } => Some(item.kind()),
            _ => None,
        };
        let tx = self.conn.transaction()?;
        let seq: u64 = tx.query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE session_id = ?1",
            params![session.as_str()],
            |r| r.get(0),
        )?;
        tx.execute(
            "INSERT INTO events (session_id, seq, turn_id, type, item_kind, at, body) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                session.as_str(),
                seq,
                turn.map(|t| t.as_str()),
                body.type_name(),
                item_kind,
                at,
                body_json
            ],
        )?;
        let cursor = tx.last_insert_rowid() as u64;
        tx.commit()?;
        Ok(Event {
            cursor,
            session: session.clone(),
            seq,
            turn: turn.cloned(),
            at: at.to_owned(),
            body,
        })
    }

    pub fn max_cursor(&self) -> Result<u64> {
        Ok(self
            .conn
            .query_row("SELECT COALESCE(MAX(cursor), 0) FROM events", [], |r| {
                r.get(0)
            })?)
    }

    /// Events with `after < cursor <= upto`, optionally only for `sessions`, in cursor order.
    pub fn events_between(
        &self,
        after: u64,
        upto: u64,
        sessions: &[SessionId],
        limit: u32,
    ) -> Result<Vec<Event>> {
        let mut stmt = self.conn.prepare(
            "SELECT cursor, session_id, seq, turn_id, at, body FROM events WHERE cursor > ?1 AND cursor <= ?2 ORDER BY cursor LIMIT ?3",
        )?;
        let mut out = Vec::new();
        let mut last = after;
        // Page through so a session filter does not starve the limit.
        loop {
            let rows: Vec<Event> = stmt
                .query_map(
                    params![
                        last.min(i64::MAX as u64) as i64,
                        upto.min(i64::MAX as u64) as i64,
                        limit as i64
                    ],
                    event_from_row,
                )?
                .collect::<std::result::Result<Vec<_>, _>>()?
                .into_iter()
                .collect::<Result<Vec<_>>>()?;
            if rows.is_empty() {
                break;
            }
            last = rows.last().map(|e| e.cursor).unwrap_or(last);
            out.extend(
                rows.into_iter()
                    .filter(|e| sessions.is_empty() || sessions.contains(&e.session)),
            );
            if out.len() >= limit as usize {
                out.truncate(limit as usize);
                break;
            }
        }
        Ok(out)
    }

    /// A session's events with `seq > after_seq`, in order.
    pub fn session_events(
        &self,
        session: &SessionId,
        after_seq: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        let mut stmt = self.conn.prepare(
            "SELECT cursor, session_id, seq, turn_id, at, body FROM events WHERE session_id = ?1 AND seq > ?2 ORDER BY seq LIMIT ?3",
        )?;
        let rows = stmt.query_map(
            params![
                session.as_str(),
                after_seq.min(i64::MAX as u64) as i64,
                limit as i64
            ],
            event_from_row,
        )?;
        rows.map(|r| r?).collect()
    }

    /// The newest `rate_limit` item reported by any session of this provider account.
    pub fn latest_rate_limit(
        &self,
        provider: &ProviderId,
        account: &AccountId,
    ) -> Result<Option<(RateLimit, String)>> {
        let row: Option<(String, String)> = self
            .conn
            .query_row(
                "SELECT e.body, e.at FROM events e JOIN sessions s ON s.id = e.session_id
                 WHERE e.item_kind = 'rate_limit' AND s.provider = ?1 AND s.account = ?2
                 ORDER BY e.cursor DESC LIMIT 1",
                params![provider.as_str(), account.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((body, at)) = row else {
            return Ok(None);
        };
        match serde_json::from_str::<EventBody>(&body)? {
            EventBody::ItemCompleted { item }
            | EventBody::ItemStarted { item }
            | EventBody::ItemUpdated { item } => match item.body {
                ItemBody::RateLimit(r) => Ok(Some((r, at))),
                _ => Ok(None),
            },
            _ => Ok(None),
        }
    }

    // ---- requests ----

    pub fn insert_request(
        &self,
        session: &SessionId,
        turn: Option<&TurnId>,
        native_key: &str,
        generation: u64,
        request: &Request,
        at: &str,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO requests (id, session_id, turn_id, native_key, generation, body, state, opened_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                request.request_id.as_str(),
                session.as_str(),
                turn.map(|t| t.as_str()),
                native_key,
                generation,
                serde_json::to_string(request)?,
                request.state.as_str(),
                at
            ],
        )?;
        Ok(())
    }

    pub fn get_request(&self, id: &RequestId) -> Result<Option<StoredRequest>> {
        self
            .conn
            .query_row(
                "SELECT body, session_id, turn_id, native_key, generation FROM requests WHERE id = ?1",
                params![id.as_str()],
                request_from_row,
            )
            .optional()?
            .transpose()
    }

    /// When a request was opened, and answered or cancelled.
    pub fn request_times(&self, id: &RequestId) -> Result<Option<(String, Option<String>)>> {
        Ok(self
            .conn
            .query_row(
                "SELECT opened_at, answered_at FROM requests WHERE id = ?1",
                params![id.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }

    /// Record the final state of a request (answered or cancelled).
    pub fn resolve_request(&self, request: &Request, at: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE requests SET body = ?2, state = ?3, answered_by = ?4, answered_at = ?5 WHERE id = ?1",
            params![
                request.request_id.as_str(),
                serde_json::to_string(request)?,
                request.state.as_str(),
                request.answered_by,
                at
            ],
        )?;
        Ok(())
    }

    pub fn pending_requests(&self, session: &SessionId) -> Result<Vec<StoredRequest>> {
        let mut stmt = self.conn.prepare(
            "SELECT body, session_id, turn_id, native_key, generation FROM requests
             WHERE session_id = ?1 AND state = 'pending' ORDER BY opened_at",
        )?;
        let rows = stmt.query_map(params![session.as_str()], request_from_row)?;
        rows.map(|r| r?).collect()
    }

    // ---- accounts ----

    pub fn add_account(&self, a: &Account) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO accounts (provider, id, dir) VALUES (?1, ?2, ?3)",
            params![
                a.provider.as_str(),
                a.id.as_str(),
                a.dir.clone().unwrap_or_default()
            ],
        )?;
        Ok(())
    }

    pub fn list_accounts(&self, provider: Option<&ProviderId>) -> Result<Vec<Account>> {
        let mut stmt = self
            .conn
            .prepare("SELECT provider, id, dir FROM accounts ORDER BY provider, id")?;
        let rows = stmt.query_map([], |r| {
            Ok(Account {
                provider: ProviderId(r.get(0)?),
                id: AccountId(r.get(1)?),
                dir: Some(r.get(2)?),
            })
        })?;
        let mut out = Vec::new();
        for a in rows {
            let a = a?;
            if provider.is_none_or(|p| p == &a.provider) {
                out.push(a);
            }
        }
        Ok(out)
    }

    pub fn get_account(&self, provider: &ProviderId, id: &AccountId) -> Result<Option<Account>> {
        Ok(self
            .list_accounts(Some(provider))?
            .into_iter()
            .find(|a| &a.id == id))
    }
}

fn valid_history(history: &HistoryCommitment) -> bool {
    let mut seen = std::collections::HashSet::new();
    history.interrupted_turn_ids.len() as u64 <= history.turn_count
        && history.interrupted_turn_ids.iter().all(|id| {
            !id.is_empty()
                && !id.chars().any(|c| c.is_whitespace() || c.is_control())
                && seen.insert(id)
        })
        && [&history.sha256, &history.rollout_sha256]
            .into_iter()
            .all(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn validate_binding(s: &SessionInfo) -> Result<()> {
    if let Some(history) = &s.history_commitment
        && (!s.strict_resume
            || !valid_history(history)
            || history.turn_count - (history.interrupted_turn_ids.len() as u64)
                < s.expected_turn_count.unwrap_or_default()
            || s.expected_last_turn_id
                .as_ref()
                .is_some_and(|id| history.interrupted_turn_ids.contains(id)))
    {
        return Err(StoreError::InvalidHistory);
    }
    if s.strict_resume
        && (s.provider.as_str() != "codex"
            || s.native_id.as_deref().is_none_or(str::is_empty)
            || s.home.as_deref().is_none_or(str::is_empty)
            || s.path.as_deref().is_none_or(str::is_empty)
            || s.expected_turn_count.is_some() != s.expected_last_turn_id.is_some())
    {
        return Err(StoreError::InvalidBinding);
    }
    if s.source_policy.is_some()
        && (!s.strict_resume
            || s.policy.mode != PolicyMode::Ask
            || s.policy.network
            || !s.policy.allow_dirs.is_empty()
            || s.policy.allow_api_keys
            || s.expected_turn_count == Some(0)
            || s.expected_last_turn_id
                .as_deref()
                .is_some_and(str::is_empty))
    {
        return Err(StoreError::InvalidBinding);
    }
    Ok(())
}

const SESSION_SELECT: &str = "SELECT s.id, s.provider, s.account, s.native_id, s.cwd, s.model, s.effort, s.policy, s.labels, s.state, s.limited, s.title, s.created_at, s.updated_at,
    (SELECT COUNT(*) FROM turns t WHERE t.session_id = s.id),
    (SELECT COUNT(*) FROM requests r WHERE r.session_id = s.id AND r.state = 'pending'),
    (SELECT COALESCE(MAX(cursor), 0) FROM events e WHERE e.session_id = s.id),
    s.env, s.strict_resume, s.home, s.path, s.expected_turn_count, s.expected_last_turn_id, s.source_policy, s.history_commitment, s.continued
    FROM sessions s";

fn session_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Result<SessionInfo>> {
    let policy: String = r.get(7)?;
    let labels: String = r.get(8)?;
    let state: String = r.get(9)?;
    let limited: Option<String> = r.get(10)?;
    let env: Option<String> = r.get(17)?;
    let build = || -> Result<SessionInfo> {
        let info = SessionInfo {
            id: SessionId(r.get(0)?),
            provider: ProviderId(r.get(1)?),
            account: AccountId(r.get(2)?),
            native_id: r.get(3)?,
            strict_resume: r.get(18)?,
            continued: r.get(25)?,
            background_tasks: 0,
            home: r.get(19)?,
            path: r.get(20)?,
            expected_turn_count: r.get(21)?,
            expected_last_turn_id: r.get(22)?,
            source_policy: match r.get::<_, Option<String>>(23)?.as_deref() {
                None => None,
                Some("read_only_on_request") => Some(CodexSourcePolicy::ReadOnlyOnRequest),
                Some(_) => return Err(StoreError::InvalidBinding),
            },
            history_commitment: r
                .get::<_, Option<String>>(24)?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?,
            cwd: r.get(4)?,
            model: r.get(5)?,
            effort: r.get(6)?,
            policy: serde_json::from_str(&policy)?,
            labels: serde_json::from_str(&labels)?,
            env: env
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?
                .unwrap_or_default(),
            state: SessionState::parse(&state).unwrap_or(SessionState::Idle),
            limited: limited.as_deref().map(serde_json::from_str).transpose()?,
            title: r.get(11)?,
            created_at: r.get(12)?,
            updated_at: r.get(13)?,
            turns: r.get::<_, i64>(14)? as u32,
            pending_requests: r.get::<_, i64>(15)? as u32,
            active_turn_id: None,
            live: false,
            last_cursor: r.get::<_, i64>(16)? as u64,
        };
        if info.source_policy.is_some() || info.history_commitment.is_some() {
            validate_binding(&info)?;
        }
        Ok(info)
    };
    Ok(build())
}

fn event_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Result<Event>> {
    let body: String = r.get(5)?;
    let cursor: i64 = r.get(0)?;
    let session: String = r.get(1)?;
    let seq: i64 = r.get(2)?;
    let turn: Option<String> = r.get(3)?;
    let at: String = r.get(4)?;
    Ok(serde_json::from_str::<EventBody>(&body)
        .map_err(StoreError::from)
        .map(|body| Event {
            cursor: cursor as u64,
            session: SessionId(session),
            seq: seq as u64,
            turn: turn.map(TurnId),
            at,
            body,
        }))
}

fn request_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Result<StoredRequest>> {
    let body: String = r.get(0)?;
    let session: String = r.get(1)?;
    let turn: Option<String> = r.get(2)?;
    let native_key: String = r.get(3)?;
    let generation: i64 = r.get(4)?;
    Ok(serde_json::from_str::<Request>(&body)
        .map_err(StoreError::from)
        .map(|request| StoredRequest {
            request,
            session: SessionId(session),
            turn: turn.map(TurnId),
            native_key,
            generation: generation as u64,
        }))
}

fn set_mode(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

#[cfg(test)]
mod tests {
    use super::*;
    use auriga_protocol::rpc::ImportStatus;
    use std::collections::BTreeMap;

    fn session(id: &str) -> SessionInfo {
        SessionInfo {
            continued: false,
            background_tasks: 0,
            id: id.into(),
            provider: "claude".into(),
            account: "default".into(),
            native_id: None,
            strict_resume: false,
            home: None,
            path: None,
            expected_turn_count: None,
            expected_last_turn_id: None,
            source_policy: None,
            history_commitment: None,
            cwd: "/tmp".into(),
            model: None,
            effort: None,
            policy: Policy::ask(),
            labels: BTreeMap::from([("consumer".into(), "test".into())]),
            env: BTreeMap::new(),
            state: SessionState::Idle,
            limited: None,
            title: None,
            created_at: "2026-12-05T00:00:00.000Z".into(),
            updated_at: "2026-12-05T00:00:00.000Z".into(),
            turns: 0,
            pending_requests: 0,
            active_turn_id: None,
            live: false,
            last_cursor: 0,
        }
    }

    fn adopted(id: &str) -> SessionInfo {
        SessionInfo {
            provider: "codex".into(),
            native_id: Some("thread-1".into()),
            strict_resume: true,
            home: Some("/example/codex".into()),
            path: Some("/example/codex/sessions/rollout.jsonl".into()),
            expected_turn_count: Some(3),
            expected_last_turn_id: Some("turn-3".into()),
            ..session(id)
        }
    }

    fn checkpoint() -> HistoryCommitment {
        HistoryCommitment {
            turn_count: 3,
            sha256: "a".repeat(64),
            rollout_bytes: 512,
            rollout_sha256: "b".repeat(64),
            pending: false,
            interrupted_turn_ids: vec![],
        }
    }

    #[test]
    fn history_cas_is_durable_across_competing_connections_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.db");
        let a = Store::open(&path).unwrap();
        let b = Store::open(&path).unwrap();
        let mut info = adopted("strict");
        let id = &info.id;
        let first = checkpoint();
        // Legacy rows have no interrupted ID list. Their serialized value
        // must remain a valid CAS operand after the upgrade.
        let wire = serde_json::to_string(&first).unwrap();
        assert!(!wire.contains("interrupted_turn_ids"));
        assert_eq!(
            serde_json::from_str::<HistoryCommitment>(&wire).unwrap(),
            first
        );
        let pending = HistoryCommitment {
            pending: true,
            ..first.clone()
        };
        let next = HistoryCommitment {
            turn_count: 4,
            sha256: "c".repeat(64),
            rollout_bytes: 768,
            rollout_sha256: "d".repeat(64),
            pending: false,
            interrupted_turn_ids: vec![],
        };
        info.history_commitment = Some(first.clone());
        assert!(a.begin_import("op", "request").unwrap());
        assert!(a.commit_import("op", &info).unwrap());
        assert_eq!(b.get_session(id).unwrap().unwrap(), info);
        assert!(a.update_history(id, &first, &next).is_err());
        a.update_history(id, &first, &pending).unwrap();
        assert!(b.update_history(id, &first, &pending).is_err());
        drop(a);
        drop(b);

        let st = Store::open(&path).unwrap();
        assert_eq!(
            st.get_session(id)
                .unwrap()
                .unwrap()
                .history_commitment
                .as_ref(),
            Some(&pending)
        );
        assert!(st.update_history(id, &pending, &first).is_err());
        let mut invalid = next.clone();
        invalid.rollout_bytes = 0;
        assert!(st.update_history(id, &pending, &invalid).is_err());
        st.update_history(id, &pending, &next).unwrap();
        assert!(st.update_history(id, &pending, &next).is_err());
        drop(st);

        let st = Store::open(&path).unwrap();
        assert_eq!(
            st.get_session(id)
                .unwrap()
                .unwrap()
                .history_commitment
                .as_ref(),
            Some(&next)
        );
        st.set_session_state(id, SessionState::Ended, None, "now")
            .unwrap();
        let pending = HistoryCommitment {
            pending: true,
            ..next.clone()
        };
        assert!(st.update_history(id, &next, &pending).is_err());
    }

    #[test]
    fn interrupted_history_is_append_only_and_excludes_the_imported_prefix() {
        let st = Store::open_in_memory().unwrap();
        let mut info = adopted("strict");
        let mut history = checkpoint();
        history.interrupted_turn_ids.push("turn-4".into());
        info.history_commitment = Some(history.clone());
        assert!(matches!(
            st.insert_session(&info),
            Err(StoreError::InvalidHistory)
        ));

        history.turn_count = 6;
        history.interrupted_turn_ids.push("turn-5".into());
        info.history_commitment = Some(history.clone());
        st.insert_session(&info).unwrap();
        let pending = HistoryCommitment {
            pending: true,
            ..history.clone()
        };
        st.update_history(&info.id, &history, &pending).unwrap();
        for bad in [
            vec!["turn-4"],
            vec!["turn-5", "turn-4"],
            vec!["turn-4", "turn-5", "turn-6", "turn-7"],
            vec!["turn-4", "turn-5", "turn-3"],
            vec!["turn-4", "turn-5", "turn-4"],
            vec!["turn-4", "turn-5", ""],
            vec!["turn-4", "turn-5", " turn-7"],
            vec!["turn-4", "turn-5", "turn-7\n"],
        ] {
            let invalid = HistoryCommitment {
                turn_count: 7,
                interrupted_turn_ids: bad.into_iter().map(String::from).collect(),
                ..history.clone()
            };
            assert!(matches!(
                st.update_history(&info.id, &pending, &invalid),
                Err(StoreError::InvalidHistory)
            ));
        }
        history.turn_count = 7;
        history.interrupted_turn_ids.push("turn-7".into());
        st.update_history(&info.id, &pending, &history).unwrap();
        let pending = HistoryCommitment {
            pending: true,
            ..history.clone()
        };
        st.update_history(&info.id, &history, &pending).unwrap();
        history.turn_count = 8;
        st.update_history(&info.id, &pending, &history).unwrap();
        assert_eq!(
            st.get_session(&info.id)
                .unwrap()
                .unwrap()
                .history_commitment,
            Some(history)
        );
    }

    #[test]
    fn rejects_malformed_or_truncated_history_metadata() {
        let st = Store::open_in_memory().unwrap();
        let mut info = adopted("strict");
        for corrupt in [
            HistoryCommitment {
                sha256: "short".into(),
                ..checkpoint()
            },
            HistoryCommitment {
                rollout_sha256: "z".repeat(64),
                ..checkpoint()
            },
            HistoryCommitment {
                turn_count: 2,
                ..checkpoint()
            },
        ] {
            info.history_commitment = Some(corrupt);
            assert!(matches!(
                st.insert_session(&info),
                Err(StoreError::InvalidHistory)
            ));
        }
        let mut ordinary = session("regular");
        ordinary.history_commitment = Some(checkpoint());
        assert!(matches!(
            st.insert_session(&ordinary),
            Err(StoreError::InvalidHistory)
        ));
    }

    #[test]
    fn legacy_strict_binding_cannot_be_silently_reanchored() {
        let st = Store::open_in_memory().unwrap();
        let mut info = adopted("legacy");
        info.source_policy = Some(CodexSourcePolicy::ReadOnlyOnRequest);
        info.policy.network = false;
        assert!(st.begin_import("legacy-op", "request").unwrap());
        assert!(st.commit_import("legacy-op", &info).unwrap());
        let conn = st.conn;
        conn.execute_batch("ALTER TABLE sessions DROP COLUMN history_commitment")
            .unwrap();
        let st = Store::init(conn).unwrap();
        assert_eq!(st.get_session(&info.id).unwrap().unwrap(), info);
        let pending = HistoryCommitment {
            pending: true,
            ..checkpoint()
        };
        assert!(
            st.update_history(&info.id, &checkpoint(), &pending)
                .is_err()
        );
        st.set_session_state(&info.id, SessionState::Ended, None, "now")
            .unwrap();
        let closed = st.get_session(&info.id).unwrap().unwrap();
        assert_eq!(closed.state, SessionState::Ended);
        assert!(closed.history_commitment.is_none());
        assert!(!st.native_owned("thread-1").unwrap());
        st.conn
            .execute("UPDATE sessions SET history_commitment = 'null'", [])
            .unwrap();
        assert!(st.get_session(&info.id).is_err());
    }

    #[test]
    fn import_cancellation_is_durable_and_never_implies_worker_exit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let st = Store::open(&path).unwrap();
        assert_eq!(
            st.import_record("early").unwrap().status,
            ImportStatus::Missing
        );
        let tombstone = st.cancel_import("early").unwrap();
        assert_eq!(tombstone.status, ImportStatus::Cancelled);
        assert!(tombstone.request.is_none());
        assert!(st.begin_import("pending", "request").unwrap());
        assert!(!st.begin_import("pending", "different").unwrap());
        let pending = st.cancel_import("pending").unwrap();
        assert_eq!(pending.status, ImportStatus::Pending);
        assert!(pending.cancel_requested);
        assert_eq!(pending.request.as_deref(), Some("request"));
        drop(st);

        let st = Store::open(&path).unwrap();
        assert_eq!(st.import_record("early").unwrap(), tombstone);
        assert!(!st.begin_import("early", "late").unwrap());
        assert_eq!(st.import_record("pending").unwrap(), pending);
        let info = adopted("session");
        assert!(!st.commit_import("pending", &info).unwrap());
        assert!(st.get_session(&info.id).unwrap().is_none());
        let cancelled = st.finish_import("pending").unwrap();
        assert_eq!(cancelled.status, ImportStatus::Cancelled);
        assert_eq!(st.finish_import("pending").unwrap(), cancelled);
        assert!(!st.begin_import("pending", "retry").unwrap());
    }

    #[test]
    fn conflicting_session_rolls_back_import_decision_and_restores_sync() {
        let st = Store::open_in_memory().unwrap();
        st.insert_session(&adopted("owner")).unwrap();
        let info = adopted("candidate");
        assert!(st.begin_import("op", "request").unwrap());
        assert!(matches!(
            st.commit_import("op", &info),
            Err(StoreError::NativeOwned)
        ));
        assert_eq!(
            st.import_record("op").unwrap().status,
            ImportStatus::Pending
        );
        assert!(st.get_session(&info.id).unwrap().is_none());
        let sync: i64 = st
            .conn
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(sync, 1); // NORMAL
        let failed = st.finish_import("op").unwrap();
        assert_eq!(failed.status, ImportStatus::Failed);
        assert_eq!(st.cancel_import("op").unwrap(), failed);
        assert!(!st.commit_import("op", &info).unwrap());
    }

    #[test]
    fn committed_import_survives_restart_and_cannot_be_cancelled_or_repeated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let st = Store::open(&path).unwrap();
        let info = adopted("session");
        assert!(!st.commit_import("op", &info).unwrap());
        assert!(st.begin_import("op", "request").unwrap());
        assert!(st.commit_import("op", &info).unwrap());
        drop(st);

        let st = Store::open(&path).unwrap();
        let committed = st.import_record("op").unwrap();
        assert_eq!(committed.status, ImportStatus::Committed);
        assert_eq!(committed.session.as_ref(), Some(&info.id));
        assert_eq!(
            st.migration_for_session(&info.id).unwrap().as_deref(),
            Some("op")
        );
        assert!(
            st.migration_for_session(&"unrelated".into())
                .unwrap()
                .is_none()
        );
        assert_eq!(st.get_session(&info.id).unwrap().unwrap(), info);
        assert_eq!(st.cancel_import("op").unwrap(), committed);
        assert_eq!(st.finish_import("op").unwrap(), committed);
        assert!(!st.begin_import("op", "retry").unwrap());
        assert!(!st.commit_import("op", &info).unwrap());
    }

    #[test]
    fn racing_cancel_and_commit_agree_on_a_single_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let writer = Store::open(&path).unwrap();
        let canceller = Store::open(&path).unwrap();
        assert!(writer.begin_import("op", "request").unwrap());
        let info = adopted("session");
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let gate = &barrier;
            let cancel = scope.spawn(move || {
                gate.wait();
                canceller.cancel_import("op").unwrap()
            });
            barrier.wait();
            let committed = writer.commit_import("op", &info).unwrap();
            let result = cancel.join().unwrap();
            assert_eq!(writer.import_record("op").unwrap(), result);
            assert_eq!(writer.get_session(&info.id).unwrap().is_some(), committed);
            if committed {
                assert_eq!(result.status, ImportStatus::Committed);
                assert_eq!(result.session, Some(info.id));
                assert!(!result.cancel_requested);
            } else {
                assert_eq!(result.status, ImportStatus::Pending);
                assert!(result.cancel_requested);
                assert!(result.session.is_none());
            }
        });
    }

    #[test]
    fn upgrades_legacy_sessions_and_persists_strict_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let legacy = Connection::open(&path).unwrap();
        legacy
            .execute_batch(
                "CREATE TABLE sessions (
                id TEXT PRIMARY KEY, provider TEXT, account TEXT, native_id TEXT,
                cwd TEXT, model TEXT, effort TEXT, policy TEXT, labels TEXT,
                state TEXT, limited TEXT, title TEXT, created_at TEXT, updated_at TEXT
             );
             INSERT INTO sessions VALUES (
                'old','codex','default','existing','/tmp',NULL,NULL,'{}','{}',
                'idle',NULL,NULL,'now','now'
             );",
            )
            .unwrap();
        drop(legacy);
        let st = Store::open(&path).unwrap();
        let old = st.get_session(&"old".into()).unwrap().unwrap();
        assert!(!old.strict_resume && old.home.is_none() && old.env.is_empty());
        assert!(old.source_policy.is_none());
        assert!(old.history_commitment.is_none());
        assert!(st.native_owned("existing").unwrap());
        let mut strict = adopted("new");
        strict.history_commitment = Some(checkpoint());
        strict.source_policy = Some(CodexSourcePolicy::ReadOnlyOnRequest);
        strict.policy.network = false;
        st.insert_session(&strict).unwrap();
        let saved: String = st
            .conn
            .query_row(
                "SELECT source_policy FROM sessions WHERE id = 'new'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(saved, "read_only_on_request");
        drop(st);
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.get_session(&strict.id).unwrap().unwrap(), strict);
        assert!(reopened.native_owned("thread-1").unwrap());
        assert!(reopened.clear_native(&strict.id).is_err());
        assert!(reopened.set_native(&strict.id, "other", None).is_err());
        assert_eq!(reopened.get_session(&strict.id).unwrap().unwrap(), strict);
    }

    #[test]
    fn source_policy_requires_strict_read_only_settings_for_fresh_and_imported_threads() {
        let st = Store::open_in_memory().unwrap();
        let mut info = adopted("strict");
        info.source_policy = Some(CodexSourcePolicy::ReadOnlyOnRequest);
        let mut invalid = info.clone();
        invalid.policy.network = false;
        invalid.strict_resume = false;
        assert!(matches!(
            st.insert_session(&invalid),
            Err(StoreError::InvalidBinding)
        ));
        assert!(matches!(
            st.insert_session(&info),
            Err(StoreError::InvalidBinding)
        ));
        info.policy.network = false;
        for policy in [
            Policy {
                mode: PolicyMode::Auto,
                ..info.policy.clone()
            },
            Policy {
                allow_api_keys: true,
                ..info.policy.clone()
            },
            Policy {
                allow_dirs: vec!["/example".into()],
                ..info.policy.clone()
            },
        ] {
            let invalid = SessionInfo {
                policy,
                ..info.clone()
            };
            assert!(matches!(
                st.insert_session(&invalid),
                Err(StoreError::InvalidBinding)
            ));
        }
        info.expected_turn_count = None;
        info.expected_last_turn_id = None;
        st.insert_session(&info).unwrap();
        assert_eq!(st.get_session(&info.id).unwrap().unwrap(), info);
    }

    #[test]
    fn corrupt_source_policy_fails_closed() {
        let st = Store::open_in_memory().unwrap();
        let mut original = adopted("original");
        original.policy.network = false;
        st.insert_session(&original).unwrap();
        assert_eq!(
            st.get_session(&original.id).unwrap(),
            Some(original.clone())
        );
        st.conn
            .execute("UPDATE sessions SET source_policy = 'unknown'", [])
            .unwrap();
        assert!(matches!(
            st.get_session(&original.id),
            Err(StoreError::InvalidBinding)
        ));
        st.conn
            .execute(
                "UPDATE sessions SET source_policy = 'read_only_on_request', policy = '{}'",
                [],
            )
            .unwrap();
        assert!(matches!(
            st.get_session(&original.id),
            Err(StoreError::InvalidBinding)
        ));
    }

    #[test]
    fn strict_ownership_covers_legacy_writers_and_release() {
        let st = Store::open_in_memory().unwrap();
        let strict = adopted("strict");
        let mut regular = session("regular");
        regular.provider = "codex".into();
        regular.native_id = Some("THREAD-1".into());
        st.insert_session(&regular).unwrap();
        assert!(matches!(
            st.insert_session(&strict),
            Err(StoreError::NativeOwned)
        ));
        st.set_session_state(&regular.id, SessionState::Ended, None, "t")
            .unwrap();
        st.insert_session(&strict).unwrap();
        assert!(matches!(
            st.set_session_state(&regular.id, SessionState::Idle, None, "t"),
            Err(StoreError::NativeOwned)
        ));
        let other = SessionInfo {
            provider: "codex".into(),
            ..session("other")
        };
        st.insert_session(&other).unwrap();
        assert!(matches!(
            st.set_native(&other.id, "thread-1", None),
            Err(StoreError::NativeOwned)
        ));
        st.set_session_state(&strict.id, SessionState::Ended, None, "t")
            .unwrap();
        assert!(!st.native_owned("thread-1").unwrap());
        assert!(
            st.set_session_state(&strict.id, SessionState::Idle, None, "t")
                .is_err()
        );
        st.set_session_state(&regular.id, SessionState::Idle, None, "t")
            .unwrap();
    }

    #[test]
    fn simultaneous_imports_cannot_both_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.db");
        let barrier = std::sync::Barrier::new(2);
        let first = Store::open(&path).unwrap();
        let second = Store::open(&path).unwrap();
        assert!(!first.native_owned("thread-1").unwrap());
        assert!(!second.native_owned("thread-1").unwrap());
        std::thread::scope(|scope| {
            let race = |store: Store, id: &str| {
                let mut info = adopted(id);
                info.account = id.into();
                barrier.wait();
                store.insert_session(&info)
            };
            let a = scope.spawn(move || race(first, "a"));
            let b = race(second, "b");
            assert!(matches!(
                (a.join().unwrap(), b),
                (Ok(()), Err(StoreError::NativeOwned)) | (Err(StoreError::NativeOwned), Ok(()))
            ));
        });
    }

    #[test]
    fn a_hand_over_changes_both_sessions_or_none() {
        let store = Store::open_in_memory().unwrap();
        let state = |id: &str| store.get_session(&id.into()).unwrap().unwrap().state;
        store.insert_session(&session("ses_old")).unwrap();
        store.insert_session(&session("ses_taken")).unwrap();
        assert!(
            store
                .hand_over(&"ses_old".into(), &session("ses_taken"))
                .is_err()
        );
        assert_ne!(state("ses_old"), SessionState::Ended);
        store
            .hand_over(&"ses_old".into(), &session("ses_new"))
            .unwrap();
        assert_eq!(state("ses_old"), SessionState::Ended);
        assert_ne!(state("ses_new"), SessionState::Ended);
    }

    #[test]
    fn seq_is_per_session_and_cursor_global() {
        let mut st = Store::open_in_memory().unwrap();
        st.insert_session(&session("a")).unwrap();
        st.insert_session(&session("b")).unwrap();
        let notice = |m: &str| EventBody::SessionNotice {
            level: NoticeLevel::Info,
            code: "t".into(),
            message: m.into(),
        };
        let e1 = st
            .append_event(&"a".into(), None, "t", notice("1"))
            .unwrap();
        let e2 = st
            .append_event(&"b".into(), None, "t", notice("2"))
            .unwrap();
        let e3 = st
            .append_event(&"a".into(), None, "t", notice("3"))
            .unwrap();
        assert_eq!((e1.seq, e2.seq, e3.seq), (1, 1, 2));
        assert!(e1.cursor < e2.cursor && e2.cursor < e3.cursor);
        assert_eq!(st.max_cursor().unwrap(), e3.cursor);
        let a = st.events_between(0, u64::MAX, &["a".into()], 10).unwrap();
        assert_eq!(a.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 2]);
        let after = st.events_between(e1.cursor, u64::MAX, &[], 10).unwrap();
        assert_eq!(after.len(), 2);
        assert_eq!(
            st.session_events(&"a".into(), 1, 10).unwrap()[0].cursor,
            e3.cursor
        );
        let info = st.get_session(&"a".into()).unwrap().unwrap();
        assert_eq!(info.last_cursor, e3.cursor);
    }

    #[test]
    fn list_filters_by_label_and_state() {
        let st = Store::open_in_memory().unwrap();
        st.insert_session(&session("a")).unwrap();
        let mut b = session("b");
        b.labels.insert("consumer".into(), "worklog".into());
        st.insert_session(&b).unwrap();
        st.set_session_state(&"b".into(), SessionState::NeedsYou, None, "t")
            .unwrap();
        let f = SessionListParams {
            labels: BTreeMap::from([("consumer".into(), "worklog".into())]),
            ..Default::default()
        };
        assert_eq!(st.list_sessions(&f).unwrap()[0].id.as_str(), "b");
        let f = SessionListParams {
            states: vec![SessionState::NeedsYou],
            ..Default::default()
        };
        assert_eq!(st.list_sessions(&f).unwrap().len(), 1);
    }

    #[test]
    fn requests_round_trip() {
        let st = Store::open_in_memory().unwrap();
        st.insert_session(&session("a")).unwrap();
        let mut req = Request {
            request_id: "req_1".into(),
            state: RequestState::Pending,
            options: DecisionKind::APPROVAL.to_vec(),
            ask: Ask::Approval(Approval {
                approval_kind: ApprovalKind::Command,
                title: "Bash: ls".into(),
                detail: None,
                tool_name: "Bash".into(),
                input: serde_json::json!({"command": "ls"}),
                item_id: None,
                blocked_path: None,
                reason: None,
                session_updates: Vec::new(),
            }),
            decision: None,
            answered_by: None,
        };
        st.insert_request(&"a".into(), None, "native-1", 3, &req, "t")
            .unwrap();
        assert_eq!(st.pending_requests(&"a".into()).unwrap().len(), 1);
        req.state = RequestState::Answered;
        req.decision = Some(Decision::Allow);
        st.resolve_request(&req, "t2").unwrap();
        let got = st.get_request(&"req_1".into()).unwrap().unwrap();
        assert_eq!(got.request.state, RequestState::Answered);
        assert_eq!(got.generation, 3);
        assert!(st.pending_requests(&"a".into()).unwrap().is_empty());
    }
}
