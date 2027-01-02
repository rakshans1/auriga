//! JSON-RPC 2.0 surface of `aurigad`.
//!
//! Framing: one JSON object per line (newline-delimited JSON), UTF-8, on the Unix socket
//! (`~/.auriga/aurigad.sock`) and on stdio. Requests carry an `id`; the daemon answers each
//! with a response carrying the same `id`. Events arrive as `event` notifications (no `id`).

use crate::decision::Decision;
use crate::event::Event;
use crate::failure::{Failure, FailureClass};
use crate::ids::{AccountId, ProviderId, RequestId, SessionId, SubscriptionId, TurnId};
use crate::item::{RateLimit, Request};
use crate::session::{ClaudePermissionMode, Input, Policy, SessionInfo, SessionState};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const JSONRPC: &str = "2.0";

/// Name of the notification that carries events.
pub const EVENT_NOTIFICATION: &str = "event";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcRequest {
    pub jsonrpc: String,
    /// Absent for notifications from client to daemon (none are defined).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcResponse {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<RpcErrorData>,
}

/// Machine-readable error detail.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RpcErrorData {
    /// Stable error name: `not_found`, `stale_request`, `invalid_state`, `invalid_params`,
    /// `not_implemented`, or `failure` (then `failure` is set).
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Failure>,
}

/// Error codes. -32700..-32600 are JSON-RPC's own.
pub mod code {
    pub const PARSE_ERROR: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL: i64 = -32603;
    /// Unknown session, request or provider.
    pub const NOT_FOUND: i64 = -32001;
    /// The request id is not the pending one (already answered, cancelled, or from a
    /// process that is gone).
    pub const STALE_REQUEST: i64 = -32002;
    /// The session cannot do that in its current state.
    pub const INVALID_STATE: i64 = -32003;
    /// The provider failed; `data.failure` carries the class.
    pub const FAILURE: i64 = -32004;
    /// Planned, not built yet.
    pub const NOT_IMPLEMENTED: i64 = -32005;
}

impl RpcError {
    pub fn new(code: i64, reason: &str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: Some(RpcErrorData {
                reason: reason.to_owned(),
                failure: None,
            }),
        }
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(code::NOT_FOUND, "not_found", message)
    }

    pub fn stale_request(message: impl Into<String>) -> Self {
        Self::new(code::STALE_REQUEST, "stale_request", message)
    }

    pub fn invalid_state(message: impl Into<String>) -> Self {
        Self::new(code::INVALID_STATE, "invalid_state", message)
    }

    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(code::INVALID_PARAMS, "invalid_params", message)
    }

    pub fn not_implemented(message: impl Into<String>) -> Self {
        Self::new(code::NOT_IMPLEMENTED, "not_implemented", message)
    }

    pub fn method_not_found(method: &str) -> Self {
        Self::new(
            code::METHOD_NOT_FOUND,
            "method_not_found",
            format!("unknown method {method}"),
        )
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(code::INTERNAL, "internal", message)
    }

    pub fn failure(f: Failure) -> Self {
        Self {
            code: code::FAILURE,
            message: f.to_string(),
            data: Some(RpcErrorData {
                reason: "failure".into(),
                failure: Some(f),
            }),
        }
    }

    pub fn reason(&self) -> Option<&str> {
        self.data.as_ref().map(|d| d.reason.as_str())
    }

    pub fn failure_class(&self) -> Option<FailureClass> {
        self.data.as_ref()?.failure.as_ref().map(|f| f.class)
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.code)
    }
}

impl std::error::Error for RpcError {}

/// `event` notification params.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventNotification {
    pub subscription: SubscriptionId,
    pub event: Event,
}

/// Every method, its params type and result type. The single source of truth for docs.
pub const METHODS: &[(&str, &str, &str, &str)] = &[
    (
        "providers.list",
        "-",
        "ProvidersListResult",
        "Installed providers: version and path.",
    ),
    (
        "providers.probe",
        "ProbeParams",
        "Probe",
        "Signed in? Plan, account and last-known limits. Spends no model tokens.",
    ),
    (
        "accounts.list",
        "AccountsListParams",
        "AccountsListResult",
        "Accounts per provider (`default` plus added config dirs).",
    ),
    (
        "accounts.add",
        "AccountsAddParams",
        "Account",
        "Register another config dir (CLAUDE_CONFIG_DIR / CODEX_HOME) as an account.",
    ),
    (
        "session.create",
        "SessionCreateParams",
        "SessionCreateResult",
        "Create a session; with `input`, start its first turn.",
    ),
    (
        "session.import",
        "SessionImportParams",
        "SessionCreateResult",
        "Verify and adopt an idle Codex thread without sending a turn.",
    ),
    (
        "session.import.status",
        "ImportRef",
        "ImportResult",
        "Read the durable decision for a migration. Missing is not a cancellation.",
    ),
    (
        "session.import.cancel",
        "ImportRef",
        "ImportResult",
        "Fence a missing or pending import. A committed session must be closed separately.",
    ),
    (
        "session.resume",
        "SessionRef",
        "SessionInfo",
        "Reopen an ended session. The CLI process starts lazily on the next turn.",
    ),
    (
        "session.list",
        "SessionListParams",
        "SessionListResult",
        "Sessions, newest first, filtered by provider, state or labels.",
    ),
    (
        "session.verify",
        "SessionRef",
        "SessionDetail",
        "Reopen a quiescent strict Codex binding and verify history without sending input.",
    ),
    (
        "session.get",
        "SessionRef",
        "SessionDetail",
        "One session with its pending requests.",
    ),
    (
        "session.close",
        "SessionRef",
        "SessionInfo",
        "Interrupt, stop the process, mark ended.",
    ),
    (
        "session.configure",
        "SessionConfigureParams",
        "SessionInfo",
        "Change the model, effort or Claude permission mode, now and for every later start.",
    ),
    (
        "session.clear",
        "SessionClearParams",
        "SessionInfo",
        "Open a new conversation in the CLI process of a continued session. Returns the session that has the process now; this one ends.",
    ),
    (
        "session.fork",
        "SessionRef",
        "SessionInfo",
        "Not implemented yet (returns not_implemented).",
    ),
    (
        "turn.start",
        "TurnStartParams",
        "TurnStartResult",
        "Start a turn, or queue it behind the running one.",
    ),
    (
        "turn.steer",
        "TurnSteerParams",
        "TurnStartResult",
        "Steer a running turn. Strict sessions require expected_turn_id. Untargeted ordinary sessions can start when idle.",
    ),
    (
        "turn.interrupt",
        "TurnInterruptParams",
        "InterruptResult",
        "Stop the running turn; pending requests are cancelled, queued turns dropped.",
    ),
    (
        "request.respond",
        "RespondParams",
        "RespondResult",
        "Answer a pending request. Stale ids are rejected.",
    ),
    (
        "request.get",
        "RequestRef",
        "RequestDetail",
        "One request in any state: what was decided, by whom and when.",
    ),
    (
        "events.subscribe",
        "SubscribeParams",
        "SubscribeResult",
        "Stream `event` notifications; replay from `after_cursor` first.",
    ),
    (
        "events.unsubscribe",
        "UnsubscribeParams",
        "OkResult",
        "Stop a subscription.",
    ),
    (
        "events.read",
        "EventsReadParams",
        "EventsReadResult",
        "Read a session's events by seq (paged replay).",
    ),
    (
        "usage.get",
        "UsageParams",
        "UsageResult",
        "Last-known usage windows for a provider account.",
    ),
    (
        "stop_all",
        "-",
        "StopAllResult",
        "Interrupt every running turn and stop every CLI process.",
    ),
    (
        "daemon.status",
        "-",
        "DaemonStatus",
        "Version, pid, uptime, socket, live sessions, clients.",
    ),
];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ProviderInfo {
    pub id: ProviderId,
    pub installed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Whether this auriga build can drive it.
    pub supported: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ProvidersListResult {
    pub providers: Vec<ProviderInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ProbeParams {
    pub provider: ProviderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<AccountId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Probe {
    pub provider: ProviderId,
    pub account: AccountId,
    pub signed_in: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// The plan as the CLI names it (`Claude Max`, `pro`, …).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization: Option<String>,
    /// `none` on a subscription sign-in; anything else means an API key is in use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_source: Option<String>,
    #[serde(default)]
    pub models: Vec<String>,
    /// Last-known limits from the event log (Claude reports them only during a turn).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<RateLimit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Failure>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Account {
    pub id: AccountId,
    pub provider: ProviderId,
    /// The CLI config dir; absent for `default`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
pub struct AccountsListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ProviderId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountsListResult {
    pub accounts: Vec<Account>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AccountsAddParams {
    pub provider: ProviderId,
    pub id: AccountId,
    pub dir: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionCreateParams {
    /// Continue this existing native session instead of starting one. The CLI is opened before
    /// the call returns, so an id it cannot resume fails here. Whoever ran the session before
    /// must have exited: auriga only knows its own processes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String")]
    pub resume: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "crate::CodexSourcePolicy")]
    pub source_policy: Option<crate::CodexSourcePolicy>,
    /// Require verified Codex identity and never fall back to a fresh thread.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub strict_resume: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<String>,
    pub provider: ProviderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<AccountId>,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default)]
    pub policy: Policy,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Extra environment variables for this session's CLI, set after auriga's own (an API-key
    /// variable is dropped unless the policy allows keys). Kept for resumes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Start the first turn right away.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Input>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SessionImportParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "crate::CodexSourcePolicy")]
    pub source_policy: Option<crate::CodexSourcePolicy>,
    /// Stable across retries. Also accepted as labels.migration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String")]
    pub migration_id: Option<String>,
    pub provider: ProviderId,
    pub account: AccountId,
    pub home: String,
    pub cwd: String,
    pub native_id: String,
    pub path: String,
    pub model: String,
    #[serde(default)]
    pub effort: Option<String>,
    pub expected_turn_count: u64,
    pub expected_last_turn_id: String,
    #[serde(default)]
    pub policy: Policy,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ImportRef {
    pub migration_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ImportStatus {
    Missing,
    Pending,
    Cancelled,
    Failed,
    Committed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ImportResult {
    pub migration_id: String,
    pub status: ImportStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionCreateResult {
    pub session: SessionInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnId>,
    /// With `policy.claude_shell_env`: the codes of the notices about what this start had to do without.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionRef {
    pub session: SessionId,
}

/// Exactly one setting per call, so that a refusal never leaves half a change behind.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SessionConfigureParams {
    pub session: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// Only for a session created with one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude_permission_mode: Option<ClaudePermissionMode>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionClearParams {
    pub session: SessionId,
    /// Labels of the new session. Those of the cleared one are not copied.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
pub struct SessionListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ProviderId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub states: Vec<SessionState>,
    /// Every label given must match.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionListResult {
    pub sessions: Vec<SessionInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionDetail {
    pub session: SessionInfo,
    pub pending: Vec<Request>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TurnStartParams {
    pub session: SessionId,
    pub input: Input,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TurnSteerParams {
    pub session: SessionId,
    pub input: Input,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "TurnId")]
    pub expected_turn_id: Option<TurnId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TurnInterruptParams {
    pub session: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "TurnId")]
    pub expected_turn_id: Option<TurnId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TurnStartResult {
    pub turn: TurnId,
    /// True when the turn waits behind a running one.
    pub queued: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct InterruptResult {
    /// False when nothing was running.
    pub interrupted: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RespondParams {
    pub request_id: RequestId,
    pub decision: Decision,
    /// Who is answering, for the audit log (e.g. `worklog`, `cli`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RespondResult {
    pub request: Request,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RequestRef {
    pub request_id: RequestId,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RequestDetail {
    pub request: Request,
    pub session: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnId>,
    pub opened_at: String,
    /// When it was answered or cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
pub struct EventFilter {
    /// Only these sessions. Empty: all sessions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sessions: Vec<SessionId>,
    /// Only these event types (`item.delta`, …). Empty: all.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub types: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeParams {
    #[serde(default)]
    pub filter: EventFilter,
    /// Replay every stored event with a larger cursor before going live. `0` replays all.
    /// Absent: live events only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_cursor: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeResult {
    pub subscription: SubscriptionId,
    /// The newest cursor at the moment of subscribing. Replay ends here; live events follow.
    pub cursor: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct UnsubscribeParams {
    pub subscription: SubscriptionId,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OkResult {
    pub ok: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventsReadParams {
    pub session: SessionId,
    /// Return events with seq greater than this. Default 0.
    #[serde(default)]
    pub after_seq: u64,
    /// Default 500, max 5000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventsReadResult {
    pub events: Vec<Event>,
    /// More events exist after the last one returned.
    pub more: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct UsageParams {
    pub provider: ProviderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<AccountId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct UsageResult {
    pub provider: ProviderId,
    pub account: AccountId,
    /// Absent until a turn has reported limits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<RateLimit>,
    /// When `limits` was reported (RFC 3339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct StopAllResult {
    /// Sessions that had a running turn or a live process.
    pub stopped: Vec<SessionId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DaemonStatus {
    #[serde(default)]
    pub capabilities: Vec<String>,
    pub version: String,
    pub protocol: u32,
    pub pid: u32,
    pub started_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub socket: Option<String>,
    pub data_dir: String,
    pub live_sessions: u32,
    pub clients: u32,
    pub cursor: u64,
}
