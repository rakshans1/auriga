use crate::failure::Failure;
use crate::ids::{ItemId, SessionId, TurnId};
use crate::item::{Item, Usage};
use crate::session::{ClaudePermissionMode, Input, Limited, SessionInfo, SessionState};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// One entry of the event log.
///
/// `seq` is per session, starts at 1 and has no gaps. `cursor` is global across all sessions
/// and strictly increasing; a client that reconnects passes its last cursor as
/// `events.subscribe.after_cursor` and receives everything after it, in order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Event {
    pub cursor: u64,
    pub session: SessionId,
    pub seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnId>,
    /// RFC 3339 with milliseconds, UTC.
    pub at: String,
    #[serde(flatten)]
    pub body: EventBody,
}

/// The event payload, tagged by `type`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type")]
pub enum EventBody {
    /// A session was created. Always the session's first event.
    #[serde(rename = "session.created")]
    SessionCreated { info: Box<SessionInfo> },
    /// The session's state changed.
    #[serde(rename = "session.state")]
    SessionState {
        state: SessionState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limited: Option<Limited>,
    },
    /// The provider's native session id is known (or changed after a lost resume).
    #[serde(rename = "session.native")]
    SessionNative {
        native_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
    },
    /// The model, effort or Claude permission mode changed. Holds the current value of each.
    #[serde(rename = "session.settings")]
    SessionSettings {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effort: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        claude_permission_mode: Option<ClaudePermissionMode>,
    },
    /// Something the user should know that is not an item: a resume that started fresh,
    /// a process stopped while idle, a daemon restart.
    #[serde(rename = "session.notice")]
    SessionNotice {
        level: NoticeLevel,
        /// Stable machine code: `resume_lost`, `idle_stopped`, `daemon_restarted`, …
        code: String,
        message: String,
    },
    /// A turn started running.
    #[serde(rename = "turn.started")]
    TurnStarted { input: Input },
    #[serde(rename = "item.started")]
    ItemStarted { item: Item },
    /// Appended text for a streaming field of an item.
    #[serde(rename = "item.delta")]
    ItemDelta {
        item_id: ItemId,
        field: DeltaField,
        delta: String,
    },
    /// The item changed (its full current value).
    #[serde(rename = "item.updated")]
    ItemUpdated { item: Item },
    /// The item's final value.
    #[serde(rename = "item.completed")]
    ItemCompleted { item: Item },
    /// The turn ended. Exactly one per started turn.
    #[serde(rename = "turn.terminal")]
    TurnTerminal {
        status: TurnStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure: Option<Failure>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
    },
}

impl EventBody {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::SessionCreated { .. } => "session.created",
            Self::SessionState { .. } => "session.state",
            Self::SessionNative { .. } => "session.native",
            Self::SessionSettings { .. } => "session.settings",
            Self::SessionNotice { .. } => "session.notice",
            Self::TurnStarted { .. } => "turn.started",
            Self::ItemStarted { .. } => "item.started",
            Self::ItemDelta { .. } => "item.delta",
            Self::ItemUpdated { .. } => "item.updated",
            Self::ItemCompleted { .. } => "item.completed",
            Self::TurnTerminal { .. } => "turn.terminal",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DeltaField {
    /// `message.text` / `reasoning.text`.
    Text,
    /// `command.output` / `tool.output`.
    Output,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Completed,
    Interrupted,
    Failed,
}

impl TurnStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NoticeLevel {
    Info,
    Warning,
    Error,
}
