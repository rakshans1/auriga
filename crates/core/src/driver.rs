//! What a provider implements. A [`Driver`] detects and probes its CLI and opens sessions; a
//! [`Live`] is one running CLI process (or one thread on a shared server) for one session.
//!
//! Drivers speak in [`DriverEvent`]s: items, requests and turn ends, already normalised. The
//! [`crate::SessionManager`] assigns turn ids, request ids, `seq` and `cursor`, applies the
//! policy, persists and fans out.

use async_trait::async_trait;
use auriga_protocol::rpc::{Account, Probe, ProviderInfo};
use auriga_protocol::*;
use std::collections::BTreeMap;
use std::path::PathBuf;
use tokio::sync::mpsc;

/// Everything a driver needs to start or resume one session.
#[derive(Debug, Clone)]
pub struct SessionSpec {
    pub session: SessionId,
    pub cwd: PathBuf,
    pub model: Option<String>,
    pub effort: Option<String>,
    /// Already merged with auriga's default `always_ask`.
    pub policy: Policy,
    pub account: Account,
    /// The native id to resume, if any.
    pub resume: Option<String>,
    /// The full child environment (PATH, keys stripped, entrypoint set).
    pub env: BTreeMap<String, String>,
}

/// Everything a driver needs to probe an account.
#[derive(Debug, Clone)]
pub struct ProbeSpec {
    pub account: Account,
    pub env: BTreeMap<String, String>,
}

/// A running session and its event stream.
pub struct Opened {
    pub live: Box<dyn Live>,
    pub events: mpsc::UnboundedReceiver<DriverEvent>,
}

/// Independently supplied identity constraints for a strict open.
#[derive(Debug, Clone)]
pub struct StrictCheck {
    pub commitment: Option<HistoryCommitment>,
    pub source_policy: Option<CodexSourcePolicy>,
    pub home: String,
    pub path: Option<String>,
    /// Exact source history on import, required prefix on subsequent opens.
    pub history: Option<(u64, String)>,
    pub reopen: bool,
    /// For keyed imports, record the private server PID before accessing a thread.
    pub worker: Option<std::sync::Arc<std::fs::File>>,
}

pub struct StrictOpened {
    pub commitment: HistoryCommitment,
    pub opened: Opened,
    pub native_id: String,
    pub path: String,
}

/// One setting of a session that can change while its process runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Setting {
    Model(String),
    Effort(String),
    PermissionMode(ClaudePermissionMode),
}

/// Normalised output of a driver. Turn ids, request ids and cursors are the manager's job.
#[derive(Debug, Clone, PartialEq)]
pub enum DriverEvent {
    /// The native session id (and model) is known.
    Native {
        native_id: String,
        model: Option<String>,
    },
    ItemStarted(Item),
    ItemDelta {
        item_id: ItemId,
        field: DeltaField,
        delta: String,
    },
    ItemUpdated(Item),
    ItemCompleted(Item),
    /// The CLI asks. `key` is the driver's handle for [`Live::respond`].
    Request {
        key: String,
        ask: Ask,
    },
    /// The CLI withdrew a request it had asked.
    RequestCancelled {
        key: String,
    },
    /// The CLI began a turn nobody sent, for example because a background task finished.
    TurnBegan,
    /// How many background tasks the CLI is running now.
    BackgroundTasks(u32),
    /// The permission mode Claude is in now: it reports one with every turn and every change, also
    /// one that followed from an answer (an approved plan, a rule for the session).
    PermissionMode(ClaudePermissionMode),
    /// The running turn ended.
    TurnEnded {
        status: TurnStatus,
        failure: Option<Failure>,
        usage: Option<Usage>,
    },
    Notice {
        level: NoticeLevel,
        code: String,
        message: String,
    },
    /// The process is gone. Sent last; the channel closes after it.
    Exited {
        code: Option<i32>,
        stderr_tail: String,
    },
}

#[async_trait]
pub trait Driver: Send + Sync {
    /// Opt in to validated inline images on non-strict sessions.
    fn supports_images(&self) -> bool {
        false
    }

    fn provider(&self) -> ProviderId;

    /// Is the CLI installed, where, which version. `path` is the login-shell PATH.
    async fn detect(&self, path: &str) -> ProviderInfo;

    /// Signed in? Plan and account. Must not spend model tokens.
    async fn probe(&self, spec: ProbeSpec) -> Result<Probe, Failure>;

    /// Start or resume a session. A resume the provider cannot honour fails with
    /// [`FailureClass::ResumeLost`]; the manager then opens a fresh one with a summary.
    async fn open(&self, spec: SessionSpec) -> Result<Opened, Failure>;

    /// Whether `open` can continue a native session that something else created.
    fn continues_sessions(&self) -> bool {
        false
    }

    /// Whether [`Live::configure`] can take this setting. Checked before anything changes.
    fn check_setting(&self, _setting: &Setting) -> Result<(), String> {
        Err(format!(
            "{} sessions keep the settings they were created with",
            self.provider()
        ))
    }

    fn supports_strict_resume(&self) -> bool {
        false
    }

    /// Open only if the provider can prove the requested identity before any turn.
    async fn open_strict(
        &self,
        _spec: SessionSpec,
        _check: StrictCheck,
    ) -> Result<StrictOpened, Failure> {
        Err(Failure::new(
            FailureClass::ProviderError,
            "strict resume unsupported",
        ))
    }
}

#[async_trait]
pub trait Live: Send {
    /// Recheck strict history on a warm writer before admitting a send.
    async fn verify_history(&mut self, _previous: &HistoryCommitment) -> Result<(), Failure> {
        Err(Failure::new(
            FailureClass::ResumeLost,
            "history verification unavailable",
        ))
    }

    /// Prove exactly one additional completed turn before publishing success.
    async fn history_checkpoint(
        &mut self,
        _previous: &HistoryCommitment,
        _status: TurnStatus,
    ) -> Result<HistoryCommitment, Failure> {
        Err(Failure::new(
            FailureClass::ResumeLost,
            "history checkpoint unavailable",
        ))
    }

    /// Start a turn with `input`. Returns once the input is handed to the CLI.
    async fn start(&mut self, input: &Input) -> Result<(), Failure>;

    /// Add input to the running turn.
    async fn steer(&mut self, input: &Input) -> Result<(), Failure>;

    /// Ask the CLI to stop the running turn. The turn's end still arrives as
    /// [`DriverEvent::TurnEnded`].
    async fn interrupt(&mut self) -> Result<(), Failure>;

    /// Answer the request the driver raised as `key`.
    async fn respond(&mut self, key: &str, decision: &Decision) -> Result<(), Failure>;

    /// Change a setting of the running process, also during a turn. Returns once the CLI confirmed it.
    async fn configure(&mut self, _setting: &Setting) -> Result<(), Failure> {
        Err(Failure::new(
            FailureClass::ProviderError,
            "settings cannot change while the session runs",
        ))
    }

    /// Stop the process. The event channel closes after [`DriverEvent::Exited`].
    async fn close(self: Box<Self>) -> Result<(), Failure>;
}
