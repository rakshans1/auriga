use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The answer to a request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Decision {
    /// Allow this one tool use.
    Allow,
    /// Allow this and remember it for the rest of the session. `rule` narrows what is
    /// remembered (provider syntax, e.g. `Bash(npm test:*)`); omitted, the provider's own
    /// suggestion (or the whole tool) is used. Never written to the user's settings files.
    AllowForSession {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rule: Option<String>,
    },
    /// Refuse; the agent sees `message` and carries on.
    Deny {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    /// Refuse and stop the turn.
    DenyAndStop {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    /// Answer a question: question text → chosen label(s) or free text.
    /// Several labels for a multi-select question are joined with ", ".
    Answer { answers: BTreeMap<String, String> },
}

impl Decision {
    pub fn kind(&self) -> DecisionKind {
        match self {
            Self::Allow => DecisionKind::Allow,
            Self::AllowForSession { .. } => DecisionKind::AllowForSession,
            Self::Deny { .. } => DecisionKind::Deny,
            Self::DenyAndStop { .. } => DecisionKind::DenyAndStop,
            Self::Answer { .. } => DecisionKind::Answer,
        }
    }

    pub fn is_allow(&self) -> bool {
        matches!(
            self,
            Self::Allow | Self::AllowForSession { .. } | Self::Answer { .. }
        )
    }
}

/// The decisions a request accepts (`Request.options`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DecisionKind {
    Allow,
    AllowForSession,
    Deny,
    DenyAndStop,
    Answer,
}

impl DecisionKind {
    pub const APPROVAL: [DecisionKind; 4] = [
        DecisionKind::Allow,
        DecisionKind::AllowForSession,
        DecisionKind::Deny,
        DecisionKind::DenyAndStop,
    ];
    pub const QUESTION: [DecisionKind; 3] = [
        DecisionKind::Answer,
        DecisionKind::Deny,
        DecisionKind::DenyAndStop,
    ];
}
