use crate::ids::{AccountId, ProviderId, SessionId};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The five-word state vocabulary shared with frnk's sidebar.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    /// A turn is running.
    Working,
    /// A turn is blocked on an approval or a question.
    NeedsYou,
    /// The last turn completed; the session can take another.
    Done,
    /// No turn ran yet, or the last one was interrupted or failed. With `limited`, the
    /// provider's usage window is exhausted until `limited.reset_at`.
    Idle,
    /// The session was closed. `session.resume` reopens it.
    Ended,
}

impl SessionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::NeedsYou => "needs_you",
            Self::Done => "done",
            Self::Idle => "idle",
            Self::Ended => "ended",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "working" => Self::Working,
            "needs_you" => Self::NeedsYou,
            "done" => Self::Done,
            "idle" => Self::Idle,
            "ended" => Self::Ended,
            _ => return None,
        })
    }
}

/// The reason attached to `idle` when a usage window is exhausted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Limited {
    /// When the window reopens (RFC 3339), if the provider said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<String>,
    /// The window that is exhausted (`five_hour`, `seven_day`, …), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<String>,
}

/// How much the agent may do without asking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PolicyMode {
    /// Every tool use that the CLI would prompt for becomes a request.
    #[default]
    Ask,
    /// File edits inside cwd and `allow_dirs` are allowed; everything else is asked.
    AutoEdits,
    /// The provider's own automatic mode (sandboxed / classifier-approved); the rest is asked.
    Auto,
    /// Everything is allowed, except `always_ask`.
    Full,
}

impl PolicyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::AutoEdits => "auto_edits",
            Self::Auto => "auto",
            Self::Full => "full",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "ask" => Self::Ask,
            "auto_edits" | "auto-edits" => Self::AutoEdits,
            "auto" => Self::Auto,
            "full" => Self::Full,
            _ => return None,
        })
    }
}

fn default_true() -> bool {
    true
}

fn is_true(b: &bool) -> bool {
    *b
}

fn is_false(b: &bool) -> bool {
    !*b
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// Claude Code's own permission modes, by its names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum ClaudePermissionMode {
    Default,
    AcceptEdits,
    Plan,
    Auto,
    DontAsk,
    BypassPermissions,
}

impl ClaudePermissionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::AcceptEdits => "acceptEdits",
            Self::Plan => "plan",
            Self::Auto => "auto",
            Self::DontAsk => "dontAsk",
            Self::BypassPermissions => "bypassPermissions",
        }
    }

    /// Whether Claude does more here without asking than in `other`. `Plan` counts as more than
    /// `Default`: in a session that has bypass available it asks nothing.
    pub fn allows_more_than(self, other: Self) -> bool {
        let rank = |mode| match mode {
            Self::DontAsk => 0,
            Self::Default => 1,
            Self::Plan => 2,
            Self::AcceptEdits => 3,
            Self::Auto => 4,
            Self::BypassPermissions => 5,
        };
        rank(self) > rank(other)
    }
}

/// Per-session approval policy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Policy {
    #[serde(default)]
    pub mode: PolicyMode,
    /// Extra directories the agent may read and edit, besides cwd.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_dirs: Vec<String>,
    /// Whether web fetch / search tools are available. Default true.
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub network: bool,
    /// Command prefixes that are always asked, whatever the mode (for example `git push`).
    /// auriga adds its own defaults (push, PR create/merge); this list extends them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub always_ask: Vec<String>,
    /// Claude only. Run in exactly this mode of Claude's own, in place of `mode`: auriga adds no
    /// `always_ask` defaults and answers nothing by itself. Claude's modes, its allow, ask and deny
    /// rules and its hooks decide what is asked, and whatever it asks waits for a person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude_permission_mode: Option<ClaudePermissionMode>,
    /// Whether `session.configure` may switch to `bypassPermissions`. auriga sets it when a session
    /// leaves that mode. A client sets it for a conversation that could do so in Claude's own UI.
    #[serde(default, skip_serializing_if = "is_false")]
    pub claude_bypass_available: bool,
    /// Keep provider API-key variables in the CLI's environment. Default false: they are
    /// removed so the CLI uses the user's subscription sign-in.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_api_keys: bool,
    /// Claude only. Each start of the CLI also gets what the user's interactive login shell exports in
    /// `cwd`, as in a terminal: API keys for the commands it runs, too. The shell only adds, to `PATH` too. Variables
    /// that choose Claude's account or endpoint stay out. What direnv sets there comes on top. Read anew each time, never stored or logged.
    #[serde(default, skip_serializing_if = "is_false")]
    pub claude_shell_env: bool,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            mode: PolicyMode::Ask,
            allow_dirs: Vec::new(),
            network: true,
            always_ask: Vec::new(),
            claude_permission_mode: None,
            claude_bypass_available: false,
            allow_api_keys: false,
            claude_shell_env: false,
        }
    }
}

impl Policy {
    pub fn ask() -> Self {
        Self::with_mode(PolicyMode::Ask)
    }

    pub fn with_mode(mode: PolicyMode) -> Self {
        Self {
            mode,
            ..Self::default()
        }
    }
}

/// What the user sends into a turn.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
pub struct Input {
    pub text: String,
    /// Images sent with the text, in order. Drivers that cannot carry images
    /// reject the input before admission. Strict sessions accept only text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(extend("maxItems" = 4))]
    pub images: Vec<ImageInput>,
}

impl Input {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: Vec::new(),
        }
    }

    /// Adds an image to the input.
    pub fn with_image(mut self, image: ImageInput) -> Self {
        self.images.push(image);
        self
    }
}

/// One image attached to an [`Input`]: exactly one of base64 data or a local file path.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[schemars(extend("oneOf" = [
    {"required":["data"],"properties":{"data":{"type":"string","minLength":1},"path":{"type":"null"}}},
    {"required":["path"],"properties":{"path":{"type":"string","pattern":"^/"},"data":{"type":"null"}}}
]))]
pub struct ImageInput {
    /// `image/jpeg`, `image/png`, `image/gif` or `image/webp`.
    #[schemars(extend("enum" = ["image/jpeg", "image/png", "image/gif", "image/webp"]))]
    pub media_type: String,
    /// The image bytes, base64 (standard alphabet, padded).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
    /// Absolute path under the session cwd or an absolute policy.allow_dirs entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

impl ImageInput {
    pub fn base64(media_type: impl Into<String>, data: impl Into<String>) -> Self {
        Self {
            media_type: media_type.into(),
            data: Some(data.into()),
            path: None,
        }
    }

    pub fn path(media_type: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            media_type: media_type.into(),
            data: None,
            path: Some(path.into()),
        }
    }
}

/// Verified native permission profile for a strict Codex session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CodexSourcePolicy {
    ReadOnlyOnRequest,
}

/// Last verified native history. Pending means a send may have reached Codex
/// and no subsequent send is safe until this writer confirms completion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HistoryCommitment {
    pub turn_count: u64,
    pub sha256: String,
    pub rollout_bytes: u64,
    pub rollout_sha256: String,
    pub pending: bool,
    /// Ordered native IDs of verified interrupted turns included in turn_count.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interrupted_turn_ids: Vec<String>,
}

/// A session as `session.get` / `session.list` report it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionInfo {
    /// Runtime-only Auriga turn ID. Required by strict steering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn_id: Option<crate::TurnId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_commitment: Option<HistoryCommitment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_policy: Option<crate::CodexSourcePolicy>,
    /// Require verified Codex identity and never fall back to a fresh thread.
    #[serde(default, skip_serializing_if = "is_false")]
    pub strict_resume: bool,
    /// Continues a native session auriga did not create (`session.create {resume}`). Its
    /// `native_id` never changes: a resume that fails is an error, not a fresh session.
    #[serde(default, skip_serializing_if = "is_false")]
    pub continued: bool,
    /// Work the CLI keeps running between turns (background commands, subagents). The process
    /// is not stopped for being idle while this is above zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub background_tasks: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_turn_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_last_turn_id: Option<String>,
    pub id: SessionId,
    pub provider: ProviderId,
    pub account: AccountId,
    /// The provider's own session/thread id, once known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_id: Option<String>,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    pub policy: Policy,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Extra environment variables for the session's CLI (`session.create {env}`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    pub state: SessionState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limited: Option<Limited>,
    /// First words of the first input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// RFC 3339.
    pub created_at: String,
    /// RFC 3339.
    pub updated_at: String,
    pub turns: u32,
    pub pending_requests: u32,
    /// Whether a CLI process is running for this session right now.
    pub live: bool,
    /// Global cursor of the session's latest event.
    pub last_cursor: u64,
}
