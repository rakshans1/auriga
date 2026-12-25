use crate::decision::{Decision, DecisionKind};
use crate::ids::{ItemId, RequestId};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One thing a turn is made of. Items start, may receive deltas and updates, and complete.
/// Instantaneous items (`usage`, `rate_limit`) arrive as a single `item.completed`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Item {
    pub id: ItemId,
    /// The subagent item this item belongs to, when a subagent produced it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ItemId>,
    pub status: ItemStatus,
    #[serde(flatten)]
    pub body: ItemBody,
}

impl Item {
    pub fn new(id: impl Into<ItemId>, status: ItemStatus, body: ItemBody) -> Self {
        Self {
            id: id.into(),
            parent: None,
            status,
            body,
        }
    }

    pub fn kind(&self) -> &'static str {
        self.body.kind()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ItemStatus {
    InProgress,
    Completed,
    Failed,
    /// A tool use the user (or policy) refused.
    Declined,
    /// Withdrawn: the turn was interrupted, or the provider cancelled the request.
    Cancelled,
}

/// The kind-specific part of an item, tagged by `kind`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ItemBody {
    /// Assistant text. Streams through `item.delta` with `field: "text"`.
    Message { text: String },
    /// Model reasoning. May be empty when the provider only reports that it thought.
    Reasoning { text: String },
    /// A shell command.
    Command {
        command: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default)]
        output: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
    },
    /// One or more file edits.
    FileChange { changes: Vec<FileChange> },
    /// Any other tool, MCP tools included.
    Tool {
        name: String,
        /// MCP server name, for MCP tools.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        server: Option<String>,
        #[serde(default)]
        input: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<String>,
    },
    /// Web search or fetch.
    Web {
        action: WebAction,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<String>,
    },
    /// The agent's todo list; each update replaces the whole list.
    Plan { entries: Vec<PlanEntry> },
    /// A subagent; its own items carry `parent` = this item's id.
    Subagent {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<String>,
    },
    /// An approval or a question waiting for `request.respond`.
    Request(Box<Request>),
    /// Token and cost accounting for the turn, as the CLI reports it.
    Usage(Usage),
    /// The plan's usage windows, as the CLI reports them.
    RateLimit(RateLimit),
}

impl ItemBody {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Message { .. } => "message",
            Self::Reasoning { .. } => "reasoning",
            Self::Command { .. } => "command",
            Self::FileChange { .. } => "file_change",
            Self::Tool { .. } => "tool",
            Self::Web { .. } => "web",
            Self::Plan { .. } => "plan",
            Self::Subagent { .. } => "subagent",
            Self::Request(_) => "request",
            Self::Usage(_) => "usage",
            Self::RateLimit(_) => "rate_limit",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FileChange {
    pub path: String,
    pub kind: FileChangeKind,
    /// Unified diff when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FileChangeKind {
    Add,
    Update,
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WebAction {
    Search,
    Fetch,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PlanEntry {
    pub text: String,
    pub status: PlanStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PlanStatus {
    Pending,
    InProgress,
    Completed,
}

/// An approval or a question. Lives inside a `request` item; the item completes when the
/// request is answered or cancelled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Request {
    pub request_id: RequestId,
    pub state: RequestState,
    /// The decisions this request accepts.
    pub options: Vec<DecisionKind>,
    #[serde(flatten)]
    pub ask: Ask,
    /// Set once answered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<Decision>,
    /// Who answered: a client name, `policy`, or `auriga` (cancelled on interrupt).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RequestState {
    Pending,
    Answered,
    Cancelled,
}

impl RequestState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Answered => "answered",
            Self::Cancelled => "cancelled",
        }
    }
}

/// What is being asked, tagged by `request_kind`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "request_kind", rename_all = "snake_case")]
pub enum Ask {
    Approval(Approval),
    Question(Question),
}

/// Permission for one tool use.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Approval {
    pub approval_kind: ApprovalKind,
    /// One line for the dialog title, e.g. `Bash: git push` or `Write hello.txt`.
    pub title: String,
    /// Longer explanation from the provider, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The provider's tool name (`Bash`, `Edit`, `mcp__github__create_pr`, …).
    pub tool_name: String,
    /// The tool's input as the provider sent it.
    #[serde(default)]
    pub input: Value,
    /// The tool item this approval gates, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<ItemId>,
    /// The path outside the allowed directories that triggered the ask, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_path: Option<String>,
    /// Why the provider asked (a rule, the mode, …), if it said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Exactly what `allow_for_session` without a `rule` adds, in the provider's own words (Claude:
    /// permission updates; a `setMode` one changes the permission mode). Absent when not known.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_updates: Vec<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalKind {
    Command,
    File,
    Tool,
    Network,
}

/// The agent asks the user something.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Question {
    pub questions: Vec<QuestionPrompt>,
    /// The tool item that asked, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<ItemId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct QuestionPrompt {
    /// The full question; also the key in `Decision::Answer.answers`.
    pub question: String,
    /// A short label for the question.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    #[serde(default)]
    pub options: Vec<QuestionOption>,
    #[serde(default)]
    pub multi_select: bool,
    /// Free text is accepted besides the options.
    #[serde(default = "crate::item::default_true")]
    pub free_text: bool,
}

pub(crate) fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct QuestionOption {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
pub struct Usage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    #[serde(default)]
    pub cache_read_tokens: u64,
    #[serde(default)]
    pub cache_write_tokens: u64,
    /// Equivalent API cost the CLI reports; on a subscription nothing is billed per token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RateLimit {
    /// The worst status across windows. (Not `status`: that is the item's own field.)
    pub limit_status: RateLimitStatus,
    #[serde(default)]
    pub windows: Vec<RateWindow>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RateWindow {
    /// `five_hour`, `seven_day`, `seven_day_opus`, … (provider names, passed through).
    pub window: String,
    pub status: RateLimitStatus,
    /// 0–100, when the provider reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_percent: Option<f64>,
    /// RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitStatus {
    Allowed,
    Warning,
    Rejected,
}
