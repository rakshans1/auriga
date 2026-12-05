use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::fmt;

/// Why something failed, in words a UI can act on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    /// The plan's usage window is exhausted; `reset_at` says when it reopens.
    UsageLimit,
    /// The CLI is not signed in, or its sign-in expired.
    Auth,
    /// The provider's CLI is not installed or not on the login PATH.
    NotInstalled,
    /// The CLI process exited unexpectedly.
    Crashed,
    /// The CLI did not answer in time.
    Timeout,
    /// The native session could not be resumed (auriga starts fresh with a summary).
    ResumeLost,
    /// The provider reported an error (API error, overload, bad request, …).
    ProviderError,
    /// The work was cancelled by the user or by `stop_all`.
    Cancelled,
}

impl FailureClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UsageLimit => "usage_limit",
            Self::Auth => "auth",
            Self::NotInstalled => "not_installed",
            Self::Crashed => "crashed",
            Self::Timeout => "timeout",
            Self::ResumeLost => "resume_lost",
            Self::ProviderError => "provider_error",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether retrying the same thing later can succeed without the user changing anything.
    pub fn default_retryable(self) -> bool {
        matches!(
            self,
            Self::UsageLimit | Self::Crashed | Self::Timeout | Self::ProviderError
        )
    }
}

impl fmt::Display for FailureClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A classified failure.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Failure {
    pub class: FailureClass,
    /// Human-readable detail, usually the provider's own words.
    pub message: String,
    pub retryable: bool,
    /// For `usage_limit`: when the window reopens (RFC 3339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<String>,
}

impl Failure {
    pub fn new(class: FailureClass, message: impl Into<String>) -> Self {
        Self {
            class,
            message: message.into(),
            retryable: class.default_retryable(),
            reset_at: None,
        }
    }

    pub fn with_reset_at(mut self, reset_at: Option<String>) -> Self {
        self.reset_at = reset_at;
        self
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.class, self.message)
    }
}

impl std::error::Error for Failure {}
