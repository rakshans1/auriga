//! The session runtime: owns CLI processes through drivers, assigns ids, applies policy,
//! records every event, and fans events out to subscribers.
//!
//! Locking: `Inner.store` and `Sess.rt` are std mutexes, never held across an `.await`.
//! `Sess.live` is an async mutex around the running [`Live`]. Lock order when both are
//! needed: take what you need from `rt`, drop it, then lock `live`.

mod attachments;
mod continued;
mod imports;
mod mode;
mod strict;
use crate::clock;
use crate::direnv;
use crate::driver::{Driver, DriverEvent, Live, ProbeSpec, SessionSpec, Setting};
use crate::env::{self, EnvOptions};
use crate::error::{CoreError, Result};
use crate::policy;
use crate::summary;
use auriga_protocol::rpc::*;
use auriga_protocol::*;
use auriga_store::{Store, StoredRequest};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, broadcast, mpsc, oneshot};

fn validate_strict_input(input: &Input) -> Result<()> {
    if input.images.is_empty() {
        return Ok(());
    }
    Err(CoreError::InvalidParams(
        "strict Codex history verification supports text inputs only".into(),
    ))
}

/// Runtime configuration.
#[derive(Debug, Clone)]
pub struct ManagerConfig {
    /// The store lives at `data_dir/auriga.db`.
    pub data_dir: PathBuf,
    /// Default consumer name (`CLAUDE_CODE_ENTRYPOINT`) when a session has no `consumer` label.
    pub consumer: String,
    /// Stop a CLI process after this long without a turn; the next turn resumes it.
    pub idle_timeout: Duration,
    /// How long an interrupt may take before the process is killed.
    pub interrupt_timeout: Duration,
    /// How long the CLI may take to open a new conversation before it is stopped. Its own hooks
    /// run in this time.
    pub clear_timeout: Duration,
    /// How long a caller waits until the CLI confirms a changed setting.
    pub configure_timeout: Duration,
    /// How long a start waits for direnv in the session's folder.
    pub direnv_timeout: Duration,
    /// Soft cap on live processes: when reached, the least recently active idle process is
    /// stopped before a new one starts.
    pub max_live: usize,
    /// `PATH` for children. `None`: the login shell's PATH (falls back to the inherited one).
    pub path: Option<String>,
    /// Base environment for children. `None`: this process's environment.
    pub base_env: Option<Vec<(String, String)>>,
}

impl ManagerConfig {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            consumer: "auriga".into(),
            idle_timeout: Duration::from_secs(300),
            interrupt_timeout: Duration::from_secs(10),
            clear_timeout: Duration::from_secs(30),
            configure_timeout: Duration::from_secs(10),
            direnv_timeout: Duration::from_secs(30),
            max_live: 16,
            path: None,
            base_env: None,
        }
    }
}

/// Cheap to clone; all clones share one runtime.
#[derive(Clone)]
pub struct SessionManager {
    inner: Arc<Inner>,
}

struct Inner {
    cfg: ManagerConfig,
    store: Mutex<Store>,
    tx: broadcast::Sender<Event>,
    drivers: BTreeMap<ProviderId, Arc<dyn Driver>>,
    sessions: Mutex<HashMap<SessionId, Arc<Sess>>>,
    /// Serializes `session.create {resume}`, so one native session gets one binding.
    continuing: AsyncMutex<()>,
    path: String,
}

struct Sess {
    id: SessionId,
    lifecycle: AsyncMutex<()>,
    live: AsyncMutex<Option<Box<dyn Live>>>,
    rt: Mutex<Rt>,
}

/// Code and text of the notice about it.
type Missing = (&'static str, &'static str);

#[derive(Default)]
struct Rt {
    owner: Option<std::fs::File>,
    detach_failed: bool,
    /// Incremented on every process start; events and requests of older processes are stale.
    generation: u64,
    is_live: bool,
    current: Option<TurnId>,
    queue: VecDeque<(TurnId, Input)>,
    last_activity: Option<Instant>,
    /// Summary to prepend to the next input after a lost resume.
    pending_prefix: Option<String>,
    /// The generation whose exit is expected (idle stop, close, interrupt kill).
    closing_gen: Option<u64>,
    interrupting: bool,
    /// native key → request id, for pending requests of the current generation.
    pending: HashMap<String, RequestId>,
    /// Tool items whose approval was refused.
    declined: HashSet<ItemId>,
    /// Background tasks the current process reported.
    background: u32,
    /// A continued session keeps its process while idle, as the CLI's own UI does: work the CLI
    /// scheduled for later exists only in that process.
    keep: bool,
    /// The CLI was asked for a new conversation and has not answered yet.
    clearing: Option<continued::Clearing>,
    /// Callers that wait for the CLI to confirm a setting, by request key.
    configuring: HashMap<String, oneshot::Sender<std::result::Result<(), Failure>>>,
    /// After a clear, until the first turn does something: the mode from before it. The new
    /// conversation gets none that allows more, unless somebody chooses it.
    at_most: Option<ClaudePermissionMode>,
    /// The CLI was told to go back to this mode, by request key, and has not answered yet.
    going_back: Option<(String, ClaudePermissionMode)>,
    /// This process was told so before.
    went_back: bool,
    /// What was last said about direnv here: the same is not said at every start.
    direnv_said: Option<&'static str>,
}

impl Rt {
    /// Stopping the process now loses nothing.
    fn may_stop(&self) -> bool {
        self.current.is_none() && self.pending.is_empty() && self.background == 0 && !self.keep
    }

    /// Requests that no turn's end will settle: background work asked them, and its process ends.
    fn take_requests_without_turn(&mut self) -> Vec<RequestId> {
        if self.current.is_some() {
            return Vec::new();
        }
        self.pending.drain().map(|(_, r)| r).collect()
    }
}

impl Sess {
    fn new(id: SessionId) -> Self {
        Self {
            id,
            lifecycle: AsyncMutex::new(()),
            live: AsyncMutex::new(None),
            rt: Mutex::new(Rt::default()),
        }
    }
    fn rt(&self) -> MutexGuard<'_, Rt> {
        self.rt.lock().unwrap_or_else(|e| e.into_inner())
    }
}

const MAX_EVENTS_READ: u32 = 5000;

impl SessionManager {
    /// Open the store, recover sessions orphaned by a previous daemon, start the idle reaper.
    /// Must be called inside a tokio runtime.
    pub async fn start(cfg: ManagerConfig, drivers: Vec<Arc<dyn Driver>>) -> Result<Self> {
        let store = Store::open(&cfg.data_dir.join("auriga.db"))?;
        let path = match &cfg.path {
            Some(p) => p.clone(),
            None => {
                let fallback = std::env::var("PATH").unwrap_or_default();
                tokio::task::spawn_blocking(env::login_path)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or(fallback)
            }
        };
        let (tx, _) = broadcast::channel(4096);
        let inner = Arc::new(Inner {
            cfg,
            store: Mutex::new(store),
            tx,
            drivers: drivers.into_iter().map(|d| (d.provider(), d)).collect(),
            sessions: Mutex::new(HashMap::new()),
            continuing: AsyncMutex::new(()),
            path,
        });
        inner.recover()?;
        let reaper = Arc::downgrade(&inner);
        let every =
            (inner.cfg.idle_timeout / 4).clamp(Duration::from_millis(50), Duration::from_secs(15));
        tokio::spawn(async move {
            let mut iv = tokio::time::interval(every);
            loop {
                iv.tick().await;
                let Some(inner) = reaper.upgrade() else {
                    return;
                };
                inner.reap_idle().await;
            }
        });
        Ok(Self { inner })
    }

    pub fn config(&self) -> &ManagerConfig {
        &self.inner.cfg
    }

    /// The PATH children are started with.
    pub fn child_path(&self) -> &str {
        &self.inner.path
    }

    pub async fn providers(&self) -> ProvidersListResult {
        let mut providers = Vec::new();
        for d in self.inner.drivers.values() {
            providers.push(d.detect(&self.inner.path).await);
        }
        ProvidersListResult { providers }
    }

    pub async fn probe(&self, provider: &ProviderId, account: Option<&AccountId>) -> Result<Probe> {
        let driver = self.inner.driver(provider)?;
        let account = self.inner.account(provider, account)?;
        let env = self
            .inner
            .child_env(&self.inner.cfg.consumer, false, &BTreeMap::new());
        let mut probe = match driver
            .probe(ProbeSpec {
                account: account.clone(),
                env,
            })
            .await
        {
            Ok(p) => p,
            Err(f) => Probe {
                provider: provider.clone(),
                account: account.id.clone(),
                signed_in: false,
                version: None,
                plan: None,
                email: None,
                organization: None,
                api_key_source: None,
                models: vec![],
                limits: None,
                failure: Some(f),
            },
        };
        if probe.limits.is_none() {
            // Providers that report limits only during a turn: the last-known ones.
            probe.limits = self
                .inner
                .store()
                .latest_rate_limit(provider, &account.id)?
                .map(|(r, _)| r);
        }
        Ok(probe)
    }

    pub fn accounts(&self, provider: Option<&ProviderId>) -> Result<AccountsListResult> {
        let mut accounts: Vec<Account> = self
            .inner
            .drivers
            .keys()
            .filter(|p| provider.is_none_or(|q| q == *p))
            .map(|p| Account {
                id: "default".into(),
                provider: p.clone(),
                dir: None,
            })
            .collect();
        accounts.extend(self.inner.store().list_accounts(provider)?);
        Ok(AccountsListResult { accounts })
    }

    pub fn add_account(&self, p: AccountsAddParams) -> Result<Account> {
        self.inner.driver(&p.provider)?;
        if p.id.as_str() == "default" {
            return Err(CoreError::InvalidParams("`default` is reserved".into()));
        }
        if !Path::new(&p.dir).is_dir() {
            return Err(CoreError::InvalidParams(format!(
                "{} is not a directory",
                p.dir
            )));
        }
        let a = Account {
            id: p.id,
            provider: p.provider,
            dir: Some(p.dir),
        };
        self.inner.store().add_account(&a)?;
        Ok(a)
    }

    fn new_session(&self, p: SessionCreateParams) -> Result<SessionInfo> {
        let inner = &self.inner;
        inner.driver(&p.provider)?;
        let account = inner.account(&p.provider, p.account.as_ref())?;
        let cwd = PathBuf::from(&p.cwd);
        if !cwd.is_absolute() || !cwd.is_dir() {
            return Err(CoreError::InvalidParams(format!(
                "cwd must be an existing absolute directory: {}",
                p.cwd
            )));
        }
        if p.policy.claude_permission_mode.is_some() && p.provider.as_str() != "claude" {
            return Err(CoreError::InvalidParams(
                "claude_permission_mode is for claude only".into(),
            ));
        }
        let now = clock::now();
        Ok(SessionInfo {
            active_turn_id: None,
            history_commitment: None,
            source_policy: p.source_policy,
            strict_resume: p.strict_resume,
            continued: false,
            background_tasks: 0,
            home: p.home,
            path: None,
            expected_turn_count: None,
            expected_last_turn_id: None,
            id: clock::new_id("ses").into(),
            provider: p.provider,
            account: account.id,
            native_id: None,
            cwd: p.cwd,
            model: p.model,
            effort: p.effort,
            policy: p.policy,
            labels: p.labels,
            env: p.env,
            state: SessionState::Idle,
            limited: None,
            title: None,
            created_at: now.clone(),
            updated_at: now,
            turns: 0,
            pending_requests: 0,
            live: false,
            last_cursor: 0,
        })
    }

    pub async fn create_session(&self, mut p: SessionCreateParams) -> Result<SessionCreateResult> {
        let inner = &self.inner;
        if p.source_policy.is_some() && !p.strict_resume {
            return Err(CoreError::InvalidParams(
                "source_policy requires strict_resume".into(),
            ));
        }
        if !p.strict_resume && p.home.is_some() {
            return Err(CoreError::InvalidParams(
                "home requires strict_resume".into(),
            ));
        }
        if p.resume.is_some() {
            return self.continue_session(p).await;
        }
        if p.strict_resume
            && let Some(input) = p.input.as_ref()
        {
            validate_strict_input(input)?;
        }
        let input = p.input.take();
        let info = self.new_session(p)?;
        if info.strict_resume {
            let mut result = self.create_strict(info, None).await?;
            if let Some(input) = input {
                result.turn = Some(self.start_turn(&result.session.id, input).await?.turn);
                result.session = inner.info(&result.session.id)?;
            }
            return Ok(result);
        }
        let input = match input {
            Some(input) => Some(inner.prepare_input(&info, input).await?),
            None => None,
        };
        inner.store().insert_session(&info)?;
        inner.emit(
            &info.id,
            None,
            EventBody::SessionCreated {
                info: Box::new(info.clone()),
            },
        );
        let turn = match input {
            Some(input) => Some(inner.clone().start_turn(&info.id, input, false).await?.turn),
            None => None,
        };
        Ok(SessionCreateResult {
            session: inner.info(&info.id)?,
            turn,
            missing: Vec::new(),
        })
    }

    pub fn list_sessions(&self, p: &SessionListParams) -> Result<SessionListResult> {
        let mut sessions = self.inner.store().list_sessions(p)?;
        for s in &mut sessions {
            self.inner.fill_runtime(s);
        }
        Ok(SessionListResult { sessions })
    }

    pub fn get_session(&self, id: &SessionId) -> Result<SessionDetail> {
        let session = self.inner.info(id)?;
        let pending = self
            .inner
            .store()
            .pending_requests(id)?
            .into_iter()
            .map(|r| r.request)
            .collect();
        Ok(SessionDetail { session, pending })
    }

    pub fn get_request(&self, id: &RequestId) -> Result<RequestDetail> {
        let store = self.inner.store();
        let (Some(stored), Some((opened_at, answered_at))) =
            (store.get_request(id)?, store.request_times(id)?)
        else {
            return Err(CoreError::NotFound(format!("request {id}")));
        };
        Ok(RequestDetail {
            request: stored.request,
            session: stored.session,
            turn: stored.turn,
            opened_at,
            answered_at,
        })
    }

    pub fn resume_session(&self, id: &SessionId) -> Result<SessionInfo> {
        let info = self.inner.info(id)?;
        if info.state == SessionState::Ended {
            if info.strict_resume {
                return Err(CoreError::InvalidState(
                    "released strict sessions must be imported again".into(),
                ));
            }
            if info.continued {
                return Err(CoreError::InvalidState(
                    "a closed continued session may have another owner; create it again with `resume`"
                        .into(),
                ));
            }
            self.inner.transition(id, SessionState::Idle, None)?;
        }
        self.inner.info(id)
    }

    pub async fn close_session(&self, id: &SessionId) -> Result<SessionInfo> {
        let info = self.inner.info(id)?;
        let sess = self.inner.sess(id)?;
        if info.strict_resume {
            return self.inner.close_strict(&sess).await;
        }
        if info.continued {
            return self.inner.close_continued(&sess).await;
        }
        self.inner.interrupt(&sess).await?;
        self.inner.stop_process(&sess, None).await;
        self.inner.set_state(id, SessionState::Ended, None);
        self.inner.info(id)
    }

    /// Change one setting of a session, at once in a running process and stored for every later one.
    pub async fn configure_session(&self, p: SessionConfigureParams) -> Result<SessionInfo> {
        let inner = &self.inner;
        let setting = match (p.model, p.effort, p.claude_permission_mode) {
            (Some(m), None, None) => Setting::Model(m),
            (None, Some(e), None) => Setting::Effort(e),
            (None, None, Some(m)) => Setting::PermissionMode(m),
            _ => {
                return Err(CoreError::InvalidParams(
                    "give exactly one of model, effort and claude_permission_mode".into(),
                ));
            }
        };
        let info = inner.info(&p.session)?;
        inner
            .driver(&info.provider)?
            .check_setting(&setting)
            .map_err(CoreError::InvalidParams)?;
        let sess = inner.sess(&p.session)?;
        let gate = sess.lifecycle.lock().await;
        let mut live = sess.live.lock().await;
        let info = inner.info(&p.session)?;
        if info.state == SessionState::Ended {
            return Err(CoreError::InvalidState("the session is ended".into()));
        }
        if let Setting::PermissionMode(mode) = setting {
            let Some(current) = info.policy.claude_permission_mode else {
                return Err(CoreError::InvalidState(
                    "auriga's own policy decides in this session, not a mode of Claude's".into(),
                ));
            };
            let bypass = ClaudePermissionMode::BypassPermissions;
            if mode == bypass && current != bypass && !info.policy.claude_bypass_available {
                return Err(CoreError::InvalidState(
                    "this session was not started with bypassPermissions available".into(),
                ));
            }
        }
        let Some(l) = live.as_mut() else {
            // Stored before anybody can start a process with the old value.
            inner.record_setting(&p.session, setting)?;
            return inner.info(&p.session);
        };
        let key = clock::new_id("set");
        let (done, answer) = oneshot::channel();
        {
            let mut rt = sess.rt();
            rt.configuring.insert(key.clone(), done);
            if matches!(setting, Setting::PermissionMode(_)) {
                // Claude can report the new mode before it confirms it.
                rt.at_most = None;
            }
        }
        if let Err(f) = l.configure(&key, &setting).await {
            sess.rt().configuring.remove(&key);
            return Err(f.into());
        }
        // Nothing waits behind this: an interrupt or an answer still reaches the CLI. Its
        // confirmation is stored when it comes, also after this call gave up.
        drop(live);
        drop(gate);
        match tokio::time::timeout(inner.cfg.configure_timeout, answer).await {
            Ok(Ok(result)) => result?,
            Ok(Err(_)) => {
                return Err(Failure::new(
                    FailureClass::Crashed,
                    "the CLI process ended before it confirmed the change",
                )
                .into());
            }
            Err(_) => {
                return Err(Failure::new(
                    FailureClass::Timeout,
                    "the CLI has not confirmed the change yet; session.settings tells if it does",
                )
                .into());
            }
        }
        inner.info(&p.session)
    }

    /// Open a new conversation in the CLI process of a continued session. The process goes to a
    /// new session, which is returned, and this one ends with its conversation intact.
    pub async fn clear_session(
        &self,
        id: &SessionId,
        labels: BTreeMap<String, String>,
    ) -> Result<SessionInfo> {
        let info = self.inner.info(id)?;
        if !info.continued || !self.inner.driver(&info.provider)?.clears_sessions() {
            return Err(CoreError::InvalidState(
                "only a continued Claude session can be cleared; create a new one instead".into(),
            ));
        }
        let sess = self.inner.sess(id)?;
        self.inner.clear_continued(&sess, labels).await
    }

    pub async fn start_turn(&self, id: &SessionId, input: Input) -> Result<TurnStartResult> {
        let input = self.prepare_turn(id, input).await?;
        self.inner.clone().start_turn(id, input, false).await
    }

    pub async fn steer(&self, id: &SessionId, input: Input) -> Result<TurnStartResult> {
        let input = self.prepare_turn(id, input).await?;
        self.inner.clone().start_turn(id, input, true).await
    }

    // Resolve files outside the writer/lifecycle locks. Admission below rechecks
    // the current state and (for targeted steer) the expected turn after this await.
    async fn prepare_turn(&self, id: &SessionId, input: Input) -> Result<Input> {
        if input.images.is_empty() {
            return Ok(input);
        }
        self.inner.prepare_input(&self.inner.info(id)?, input).await
    }

    /// Target an already running turn. Never falls through to a new send.
    pub async fn steer_turn(
        &self,
        id: &SessionId,
        input: Input,
        expected: &TurnId,
    ) -> Result<TurnStartResult> {
        let input = self.prepare_turn(id, input).await?;
        let inner = &self.inner;
        let sess = inner.sess(id)?;
        let _gate = sess.lifecycle.lock().await;
        let mut live = sess.live.lock().await;
        let info = inner.info(id)?;
        if info.strict_resume {
            validate_strict_input(&input)?;
            inner.verify_live_binding(&info)?;
            if info.state != SessionState::Working
                || !info.history_commitment.is_some_and(|h| h.pending)
            {
                return Err(CoreError::InvalidState("no active strict writer".into()));
            }
        }
        {
            let rt = sess.rt();
            if !rt.is_live
                || rt.current.as_ref() != Some(expected)
                || rt.interrupting
                || !rt.pending.is_empty()
                || (info.strict_resume && (rt.owner.is_none() || rt.detach_failed))
            {
                return Err(CoreError::InvalidState(
                    "turn is no longer steerable".into(),
                ));
            }
        }
        let writer = live
            .as_mut()
            .ok_or_else(|| CoreError::InvalidState("writer unavailable".into()))?;
        writer.steer(&input).await?;
        inner.emit(
            id,
            Some(expected),
            EventBody::SessionNotice {
                level: NoticeLevel::Info,
                code: "steered".into(),
                message: input.text,
            },
        );
        Ok(TurnStartResult {
            turn: expected.clone(),
            queued: false,
        })
    }

    pub async fn interrupt_turn(
        &self,
        id: &SessionId,
        expected: &TurnId,
    ) -> Result<InterruptResult> {
        let sess = self.inner.sess(id)?;
        let _gate = sess.lifecycle.lock().await;
        Ok(InterruptResult {
            interrupted: self.inner.interrupt_checked(&sess, Some(expected)).await?,
        })
    }

    pub async fn interrupt(&self, id: &SessionId) -> Result<InterruptResult> {
        let sess = self.inner.sess(id)?;
        Ok(InterruptResult {
            interrupted: self.inner.interrupt(&sess).await?,
        })
    }

    pub async fn respond(
        &self,
        request_id: &RequestId,
        decision: Decision,
        by: Option<String>,
    ) -> Result<RespondResult> {
        self.inner.respond(request_id, decision, by).await
    }

    /// Events after `after_cursor` (if given) followed by live events, in cursor order.
    /// Returns the cursor at subscription time.
    pub fn subscribe(
        &self,
        filter: EventFilter,
        after_cursor: Option<u64>,
    ) -> Result<(u64, mpsc::Receiver<Event>)> {
        self.inner.subscribe(filter, after_cursor)
    }

    pub fn read_events(&self, p: &EventsReadParams) -> Result<EventsReadResult> {
        self.inner.info(&p.session)?;
        let limit = p.limit.unwrap_or(500).clamp(1, MAX_EVENTS_READ);
        let mut events = self
            .inner
            .store()
            .session_events(&p.session, p.after_seq, limit + 1)?;
        let more = events.len() > limit as usize;
        events.truncate(limit as usize);
        Ok(EventsReadResult { events, more })
    }

    pub fn usage(&self, provider: &ProviderId, account: Option<&AccountId>) -> Result<UsageResult> {
        self.inner.driver(provider)?;
        let account = self.inner.account(provider, account)?;
        let latest = self
            .inner
            .store()
            .latest_rate_limit(provider, &account.id)?;
        Ok(UsageResult {
            provider: provider.clone(),
            account: account.id,
            reported_at: latest.as_ref().map(|(_, at)| at.clone()),
            limits: latest.map(|(r, _)| r),
        })
    }

    /// Interrupt every running turn and stop every process. Sessions stay resumable.
    pub async fn stop_all(&self) -> StopAllResult {
        let mut seen = HashSet::new();
        let mut stopped = Vec::new();
        while let Some(sess) = self.inner.unseen(&mut seen) {
            let (live, working) = {
                let rt = sess.rt();
                (rt.is_live, rt.current.is_some())
            };
            if !live && !working {
                continue;
            }
            let _ = self.inner.interrupt(&sess).await;
            self.inner.stop_process(&sess, Some("stopped")).await;
            stopped.push(sess.id.clone());
        }
        StopAllResult { stopped }
    }

    /// Stop every process (daemon shutdown).
    pub async fn shutdown(&self) {
        let mut seen = HashSet::new();
        while let Some(sess) = self.inner.unseen(&mut seen) {
            let _ = self.inner.interrupt(&sess).await;
            self.inner.stop_process(&sess, None).await;
        }
    }

    /// Optional features a client may rely on, from the drivers of this runtime.
    pub fn capabilities(&self) -> Vec<String> {
        let mut out = vec!["request.get.v1".into()];
        for (provider, driver) in &self.inner.drivers {
            if driver.continues_sessions() {
                out.push(format!("{provider}.continue.v1"));
            }
            if provider.as_str() == "claude" {
                out.push("claude.permission_mode.v1".into());
                out.push("claude.live_settings.v1".into());
                out.push("claude.shell_env.v1".into());
                out.push("claude.direnv.v1".into());
            }
            if driver.clears_sessions() {
                out.push(format!("{provider}.clear.v1"));
            }
            if driver.supports_strict_resume() {
                for feature in [
                    "strict_resume",
                    "import_barrier",
                    "history_commitment",
                    "verified_interrupt",
                    "read_only_adoption",
                ] {
                    out.push(format!("{provider}.{feature}.v1"));
                }
            }
        }
        out
    }

    pub fn live_count(&self) -> usize {
        self.inner
            .sessions_map()
            .values()
            .filter(|s| s.rt().is_live)
            .count()
    }

    pub fn cursor(&self) -> u64 {
        self.inner.store().max_cursor().unwrap_or(0)
    }
}

impl Inner {
    fn store(&self) -> MutexGuard<'_, Store> {
        self.store.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn sessions_map(&self) -> MutexGuard<'_, HashMap<SessionId, Arc<Sess>>> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn driver(&self, p: &ProviderId) -> Result<Arc<dyn Driver>> {
        self.drivers
            .get(p)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("unknown provider {p}")))
    }

    fn account(&self, provider: &ProviderId, id: Option<&AccountId>) -> Result<Account> {
        match id {
            None => Ok(Account {
                id: "default".into(),
                provider: provider.clone(),
                dir: None,
            }),
            Some(id) if id.as_str() == "default" => self.account(provider, None),
            Some(id) => self
                .store()
                .get_account(provider, id)?
                .ok_or_else(|| CoreError::NotFound(format!("unknown account {id} for {provider}"))),
        }
    }

    fn info(&self, id: &SessionId) -> Result<SessionInfo> {
        let mut info = self
            .store()
            .get_session(id)?
            .ok_or_else(|| CoreError::NotFound(format!("unknown session {id}")))?;
        self.fill_runtime(&mut info);
        Ok(info)
    }

    fn fill_runtime(&self, info: &mut SessionInfo) {
        if let Some(sess) = self.sessions_map().get(&info.id) {
            let rt = sess.rt();
            info.live = rt.is_live;
            info.active_turn_id = rt.current.clone();
            info.background_tasks = if rt.is_live { rt.background } else { 0 };
        }
    }

    /// The runtime record for a stored session, created on first use.
    fn sess(&self, id: &SessionId) -> Result<Arc<Sess>> {
        if let Some(s) = self.sessions_map().get(id) {
            return Ok(s.clone());
        }
        self.info(id)?;
        let mut map = self.sessions_map();
        Ok(map
            .entry(id.clone())
            .or_insert_with(|| Arc::new(Sess::new(id.clone())))
            .clone())
    }

    fn child_env(
        &self,
        consumer: &str,
        allow_api_keys: bool,
        extra: &BTreeMap<String, String>,
    ) -> BTreeMap<String, String> {
        let base = self
            .cfg
            .base_env
            .clone()
            .unwrap_or_else(|| std::env::vars().collect());
        env::build(
            base,
            &EnvOptions {
                consumer: consumer.to_owned(),
                allow_api_keys,
                path: Some(self.path.clone()),
                extra: extra
                    .iter()
                    .filter(|(k, _)| allow_api_keys || !env::is_api_key_var(k))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            },
        )
    }

    /// Append to the log and fan out. The store lock is held across both so broadcast order
    /// equals cursor order.
    fn emit(&self, session: &SessionId, turn: Option<&TurnId>, body: EventBody) -> Option<Event> {
        let mut store = self.store();
        match store.append_event(session, turn, &clock::now(), body) {
            Ok(ev) => {
                let _ = self.tx.send(ev.clone());
                Some(ev)
            }
            Err(e) => {
                eprintln!("auriga: failed to record event for {session}: {e}");
                None
            }
        }
    }

    fn set_state(&self, id: &SessionId, state: SessionState, limited: Option<Limited>) {
        if let Err(e) = self.transition(id, state, limited) {
            eprintln!("auriga: failed to store state for {id}: {e}");
        }
    }

    fn transition(
        &self,
        id: &SessionId,
        state: SessionState,
        limited: Option<Limited>,
    ) -> Result<()> {
        let store = self.store();
        if store
            .get_session(id)?
            .is_some_and(|c| c.state == state && c.limited == limited)
        {
            return Ok(());
        }
        store.set_session_state(id, state, limited.as_ref(), &clock::now())?;
        drop(store);
        self.emit(id, None, EventBody::SessionState { state, limited });
        Ok(())
    }

    fn notice(
        &self,
        id: &SessionId,
        turn: Option<&TurnId>,
        level: NoticeLevel,
        code: &str,
        message: String,
    ) {
        self.emit(
            id,
            turn,
            EventBody::SessionNotice {
                level,
                code: code.into(),
                message,
            },
        );
    }

    // ---- turns ----

    async fn start_turn(
        self: Arc<Self>,
        id: &SessionId,
        input: Input,
        steer: bool,
    ) -> Result<TurnStartResult> {
        let sess = self.sess(id)?;
        let gate = sess.lifecycle.lock().await;
        let info = self.info(id)?;
        if info.state == SessionState::Ended {
            return Err(CoreError::InvalidState(format!(
                "session {id} is ended; call session.resume first"
            )));
        }
        // Only the targeted API may steer a strict session.
        if info.strict_resume {
            validate_strict_input(&input)?;
            if steer {
                return Err(CoreError::InvalidParams(
                    "strict steer requires expected_turn_id".into(),
                ));
            }
            if sess.rt().current.is_some() {
                return Err(CoreError::InvalidState("strict turn already active".into()));
            }
            strict::clean(&info)?;
        }
        // Only a strict or continued close serializes with turn admission. A steer into a
        // running turn does not start one.
        if !info.strict_resume && !info.continued {
            drop(gate);
        }
        if steer {
            let current = sess.rt().current.clone();
            if let Some(turn) = current {
                let mut live = sess.live.lock().await;
                if let Some(l) = live.as_mut() {
                    l.steer(&input).await.map_err(CoreError::Failure)?;
                    drop(live);
                    self.emit(
                        id,
                        Some(&turn),
                        EventBody::SessionNotice {
                            level: NoticeLevel::Info,
                            code: "steered".into(),
                            message: input.text.clone(),
                        },
                    );
                    return Ok(TurnStartResult {
                        turn,
                        queued: false,
                    });
                }
            }
        }
        let turn: TurnId = clock::new_id("turn").into();
        // Nothing of this message is recorded unless a process can take it: the caller still has it then.
        if info.continued && sess.rt().current.is_none() {
            self.ensure_live(&sess, &turn)
                .await
                .map_err(CoreError::Failure)?;
        }
        let now = clock::now();
        {
            let store = self.store();
            // The queue owns attachment snapshots. Never copy them into SQLite or replay.
            store.insert_turn(&turn, id, &Input::text(&input.text), "queued", &now)?;
            let title: String = input.text.trim().chars().take(80).collect();
            if !title.is_empty() {
                store.set_title_if_empty(id, title.lines().next().unwrap_or(&title))?;
            }
        }
        {
            let mut rt = sess.rt();
            if rt.current.is_some() {
                rt.queue.push_back((turn.clone(), input));
                return Ok(TurnStartResult { turn, queued: true });
            }
            rt.current = Some(turn.clone());
            rt.interrupting = false;
        }
        self.run_turn(sess.clone(), turn.clone(), input).await;
        Ok(TurnStartResult {
            turn,
            queued: false,
        })
    }

    async fn run_turn(self: &Arc<Self>, sess: Arc<Sess>, turn: TurnId, input: Input) {
        let id = sess.id.clone();
        self.emit(
            &id,
            Some(&turn),
            EventBody::TurnStarted {
                input: Input::text(&input.text),
            },
        );
        let _ = self.store().set_turn_status(&turn, "running", None, None);
        self.set_state(&id, SessionState::Working, None);
        if let Err(f) = self.ensure_live(&sess, &turn).await {
            self.finish_turn(&sess, &turn, TurnStatus::Failed, Some(f), None);
            return;
        }
        let images = input.images;
        let text = match sess.rt().pending_prefix.take() {
            Some(prefix) => format!("{prefix}{}", input.text),
            None => input.text,
        };
        let res = {
            let mut live = sess.live.lock().await;
            match live.as_mut() {
                Some(l) => {
                    let strict = sess.rt().owner.is_some();
                    let ready = if strict {
                        self.begin_history(&id, l.as_mut()).await
                    } else {
                        Ok(())
                    };
                    match ready {
                        Ok(()) => l.start(&Input { text, images }).await,
                        Err(e) => Err(Failure::new(FailureClass::ResumeLost, e.to_string())),
                    }
                }
                None => Err(Failure::new(
                    FailureClass::Crashed,
                    "the CLI process exited before the turn started",
                )),
            }
        };
        if let Err(f) = res {
            self.finish_turn(&sess, &turn, TurnStatus::Failed, Some(f), None);
        }
    }

    /// End the current turn once: settle its requests, record, pick the session state, and
    /// start the next queued turn.
    fn finish_turn(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        turn: &TurnId,
        status: TurnStatus,
        failure: Option<Failure>,
        usage: Option<Usage>,
    ) {
        let (pending, next) = {
            let mut rt = sess.rt();
            if rt.current.as_ref() != Some(turn) {
                return;
            }
            rt.current = None;
            rt.interrupting = false;
            rt.last_activity = Some(Instant::now());
            let pending: Vec<RequestId> = rt.pending.drain().map(|(_, r)| r).collect();
            let next = rt.queue.pop_front();
            if let Some((t, _)) = &next {
                rt.current = Some(t.clone());
            }
            (pending, next)
        };
        for rid in pending {
            self.cancel_request(&rid);
        }
        let now = clock::now();
        let _ = self
            .store()
            .set_turn_status(turn, status.as_str(), failure.as_ref(), Some(&now));
        let limited = failure
            .as_ref()
            .filter(|f| f.class == FailureClass::UsageLimit)
            .map(|f| Limited {
                reset_at: f.reset_at.clone(),
                window: None,
            });
        self.emit(
            &sess.id,
            Some(turn),
            EventBody::TurnTerminal {
                status,
                failure,
                usage,
            },
        );
        match next {
            Some((t, input)) => {
                let inner = self.clone();
                let sess = sess.clone();
                tokio::spawn(async move { inner.run_turn(sess, t, input).await });
            }
            None => {
                let state = match status {
                    TurnStatus::Completed => SessionState::Done,
                    _ => SessionState::Idle,
                };
                self.set_state(&sess.id, state, limited);
            }
        }
    }

    // ---- processes ----

    /// Store a setting the CLI is in now, and tell the clients when it is news.
    fn record_setting(&self, id: &SessionId, setting: Setting) -> Result<()> {
        let info = {
            let store = self.store();
            let Some(old) = store.get_session(id)? else {
                return Err(CoreError::NotFound(format!("unknown session {id}")));
            };
            let mut new = old.clone();
            match setting {
                Setting::Model(m) => new.model = Some(m),
                Setting::Effort(e) => new.effort = Some(e),
                Setting::PermissionMode(m) => {
                    // Under auriga's own policy the mode only carries that policy out.
                    let Some(current) = old.policy.claude_permission_mode else {
                        return Ok(());
                    };
                    new.policy.claude_bypass_available |=
                        current == ClaudePermissionMode::BypassPermissions;
                    new.policy.claude_permission_mode = Some(m);
                    if m == current {
                        return Ok(());
                    }
                }
            }
            if new == old {
                return Ok(());
            }
            store.set_settings(&new, &clock::now())?;
            new
        };
        self.emit(
            id,
            None,
            EventBody::SessionSettings {
                model: info.model,
                effort: info.effort,
                claude_permission_mode: info.policy.claude_permission_mode,
            },
        );
        Ok(())
    }

    fn spec(&self, info: &SessionInfo) -> Result<SessionSpec> {
        let account = self.account(&info.provider, Some(&info.account))?;
        let consumer = info
            .labels
            .get("consumer")
            .cloned()
            .unwrap_or_else(|| self.cfg.consumer.clone());
        Ok(SessionSpec {
            session: info.id.clone(),
            cwd: PathBuf::from(&info.cwd),
            model: info.model.clone(),
            effort: info.effort.clone(),
            policy: policy::effective(&info.policy),
            account,
            resume: info.native_id.clone(),
            env: self.child_env(&consumer, info.policy.allow_api_keys, &info.env),
            from_shell: Vec::new(),
            cli_path: None,
        })
    }

    /// The spec to start the CLI with, and what the session has to do without: the variables of the user's
    /// shell, or what direnv sets in its folder. It can take seconds, so it comes before the proof that
    /// no other process has the session, never between that and the start. It holds up only this session.
    async fn start_spec(&self, info: &SessionInfo) -> Result<(SessionSpec, Vec<Missing>)> {
        let mut spec = self.spec(info)?;
        if !info.policy.claude_shell_env || info.provider.as_str() != "claude" {
            return Ok((spec, Vec::new()));
        }
        let shell = spec
            .env
            .get("SHELL")
            .cloned()
            .or_else(|| std::env::var("SHELL").ok())
            .unwrap_or_else(|| "/bin/zsh".into());
        let (limit, own) = (self.cfg.direnv_timeout, info.env.clone());
        tokio::task::spawn_blocking(move || {
            let mut missing = Vec::new();
            let mut base = spec.env.clone();
            base.remove("CLAUDE_CODE_ENTRYPOINT");
            let read = env::shell_exports(&shell, &spec.cwd, &base, Duration::from_secs(10));
            if read.is_none() {
                missing.push((
                    "shell_env_missing",
                    "Your shell did not start in time, so Claude runs without the variables it exports.",
                ));
            }
            let read = read.unwrap_or_default();
            spec.cli_path = spec.env.get("PATH").cloned();
            spec.from_shell = env::add_shell_exports(&mut spec.env, read);
            // The one that the user's shell finds first.
            let path = spec.env.get("PATH").map(String::as_str);
            let bin = direnv::find(path.unwrap_or_default());
            if let Some(bin) = bin {
                let mut base = spec.env.clone();
                base.remove("CLAUDE_CODE_ENTRYPOINT");
                let (how, changes) = direnv::load(&bin, &spec.cwd, &base, limit);
                if how == direnv::Direnv::Loaded {
                    spec.from_shell.extend(direnv::apply(&mut spec.env, &own, changes));
                }
                missing.extend(how.notice());
            }
            (spec, missing)
        })
        .await
        .map_err(|e| CoreError::InvalidState(format!("the session's environment: {e}")))
    }

    /// Say what the session has to do without. About direnv not the same at every start.
    fn say_missing(&self, sess: &Sess, turn: Option<&TurnId>, missing: &[Missing]) {
        let about = |code: &str| code.starts_with("direnv_");
        let now = missing.iter().map(|m| m.0).find(|code| about(code));
        let before = std::mem::replace(&mut sess.rt().direnv_said, now);
        for (code, text) in missing {
            if !about(code) || before != now {
                self.notice(&sess.id, turn, NoticeLevel::Warning, code, (*text).into());
            }
        }
    }

    async fn ensure_live(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        turn: &TurnId,
    ) -> std::result::Result<(), Failure> {
        let mut live = sess.live.lock().await;
        if live.is_some() {
            if sess.rt().owner.is_some() {
                self.info(&sess.id)
                    .and_then(|info| self.verify_live_binding(&info))
                    .map_err(|e| Failure::new(FailureClass::ResumeLost, e.to_string()))?;
            }
            return Ok(());
        }
        if sess.rt().detach_failed {
            return Err(Failure::new(
                FailureClass::Crashed,
                "a previous CLI process could not be confirmed stopped",
            ));
        }
        self.make_room(&sess.id).await;
        let internal = |e: CoreError| Failure::new(FailureClass::ProviderError, e.to_string());
        let info = self.info(&sess.id).map_err(internal)?;
        let driver = self.driver(&info.provider).map_err(internal)?;
        if info.strict_resume {
            let opened = self.reopen_strict(sess, &info).await.map_err(|e| match e {
                CoreError::Failure(f) => f,
                _ => Failure::new(FailureClass::ResumeLost, e.to_string()),
            })?;
            self.install(sess, &mut live, opened);
            return Ok(());
        }
        let (mut spec, missing) = self.start_spec(&info).await.map_err(internal)?;
        self.sole_owner(&info).await?;
        self.say_missing(sess, Some(turn), &missing);
        let opened = match driver.open(spec.clone()).await {
            Ok(o) => o,
            Err(f) if f.class == FailureClass::ResumeLost && !info.continued => {
                let events = self
                    .store()
                    .session_events(&info.id, 0, u32::MAX)
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|e| e.turn.as_ref() != Some(turn))
                    .collect::<Vec<_>>();
                let summary = summary::from_events(&events);
                let _ = self.store().clear_native(&info.id);
                let how = if summary.is_some() {
                    "Started a fresh session seeded with a summary of the earlier turns."
                } else {
                    "Started a fresh session."
                };
                self.notice(
                    &info.id,
                    Some(turn),
                    NoticeLevel::Warning,
                    "resume_lost",
                    format!(
                        "Could not resume {} session {}: {}. {how}",
                        info.provider,
                        info.native_id.as_deref().unwrap_or("?"),
                        f.message
                    ),
                );
                sess.rt().pending_prefix = summary;
                spec.resume = None;
                driver.open(spec).await?
            }
            Err(f) => return Err(f),
        };
        self.install(sess, &mut live, opened);
        Ok(())
    }

    fn install(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        live: &mut Option<Box<dyn Live>>,
        opened: crate::Opened,
    ) {
        let keep = self.info(&sess.id).is_ok_and(|i| i.continued);
        let generation = {
            let mut rt = sess.rt();
            rt.generation += 1;
            rt.is_live = true;
            rt.background = 0;
            rt.keep = keep;
            // It was started in the stored mode.
            (rt.at_most, rt.going_back, rt.went_back) = (None, None, false);
            rt.last_activity = Some(Instant::now());
            rt.generation
        };
        *live = Some(opened.live);
        let inner = self.clone();
        let mut sess = sess.clone();
        let mut generation = generation;
        let mut events = opened.events;
        tokio::spawn(async move {
            while let Some(ev) = events.recv().await {
                if let DriverEvent::Cleared { native_id, mode } = ev {
                    // The process and everything it says from here on belong to another session.
                    if let Some(next) = inner.hand_over(&sess, generation, &native_id, mode).await {
                        (sess, generation) = next;
                    }
                    continue;
                }
                inner.on_driver_event(&sess, generation, ev).await;
            }
            inner.on_exit(&sess, generation, None).await;
        });
    }

    /// A session not in `seen` yet, which it joins. Asked again after each one, because a clear
    /// can move a process to a new session meanwhile.
    fn unseen(&self, seen: &mut HashSet<SessionId>) -> Option<Arc<Sess>> {
        let next = self
            .sessions_map()
            .values()
            .find(|s| !seen.contains(&s.id))
            .cloned()?;
        seen.insert(next.id.clone());
        Some(next)
    }

    /// Stop the least recently active idle process when the live cap is reached.
    async fn make_room(&self, except: &SessionId) {
        let candidates: Vec<Arc<Sess>> = self.sessions_map().values().cloned().collect();
        let live: Vec<(Arc<Sess>, Option<Instant>, bool)> = candidates
            .into_iter()
            .filter(|s| &s.id != except)
            .filter_map(|s| {
                let (is_live, at, idle) = {
                    let rt = s.rt();
                    (rt.is_live, rt.last_activity, rt.may_stop())
                };
                is_live.then_some((s, at, idle))
            })
            .collect();
        if live.len() < self.cfg.max_live {
            return;
        }
        if let Some((s, _, _)) = live
            .into_iter()
            .filter(|(_, _, idle)| *idle)
            .min_by_key(|(_, at, _)| *at)
        {
            self.stop_process(&s, Some("evicted")).await;
        }
    }

    /// Stop the CLI process of a session, expecting its exit.
    async fn stop_process(&self, sess: &Arc<Sess>, notice: Option<&str>) {
        let _ = self.detach(sess, notice).await;
    }

    async fn detach(&self, sess: &Arc<Sess>, notice: Option<&str>) -> Result<()> {
        let mut live = sess.live.lock().await;
        let (l, asked) = {
            let mut rt = sess.rt();
            if notice.is_some_and(|n| matches!(n, "evicted" | "idle_stopped"))
                && rt.current.is_some()
            {
                return Ok(());
            }
            let Some(l) = live.take() else { return Ok(()) };
            if rt.current.is_none() {
                // A turn can arrive while unsubscribe is in flight. The old
                // process exit must never complete that new turn.
                rt.generation += 1;
            } else {
                rt.closing_gen = Some(rt.generation);
            }
            rt.is_live = false;
            rt.clearing = None;
            rt.configuring.clear();
            (l, rt.take_requests_without_turn())
        };
        self.withdraw(sess, asked);
        if let Err(f) = l.close().await {
            sess.rt().detach_failed = true;
            return Err(f.into());
        }
        drop(live);
        if let Some(code) = notice {
            let message = match code {
                "idle_stopped" => {
                    "The CLI process was stopped after being idle; the next turn resumes it."
                }
                "evicted" => {
                    "The CLI process was stopped to make room for another session; the next turn resumes it."
                }
                _ => "The CLI process was stopped.",
            };
            self.notice(&sess.id, None, NoticeLevel::Info, code, message.into());
        }
        Ok(())
    }

    async fn reap_idle(&self) {
        let all: Vec<Arc<Sess>> = self.sessions_map().values().cloned().collect();
        for sess in all {
            let due = {
                let rt = sess.rt();
                rt.is_live
                    && rt.may_stop()
                    && rt
                        .last_activity
                        .is_some_and(|t| t.elapsed() >= self.cfg.idle_timeout)
            };
            if due {
                self.stop_process(&sess, Some("idle_stopped")).await;
            }
        }
    }

    async fn on_exit(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        generation: u64,
        exit: Option<(Option<i32>, String)>,
    ) {
        let (turn, expected, asked) = {
            let mut rt = sess.rt();
            if rt.generation != generation {
                return;
            }
            let expected = rt.closing_gen == Some(generation) || rt.interrupting;
            rt.is_live = false;
            rt.clearing = None;
            rt.configuring.clear();
            let asked = rt.take_requests_without_turn();
            (rt.current.clone(), expected, asked)
        };
        self.withdraw(sess, asked);
        {
            // A crashed process leaves its Live in the slot.
            let mut live = sess.live.lock().await;
            let left = if sess.rt().generation == generation {
                live.take()
            } else {
                None
            };
            // Its output ended, which does not prove that it did.
            if let Some(l) = left
                && l.close().await.is_err()
            {
                sess.rt().detach_failed = true;
            }
        }
        let Some(turn) = turn else { return };
        if expected {
            self.finish_turn(sess, &turn, TurnStatus::Interrupted, None, None);
        } else {
            let (code, tail) = exit.unwrap_or((None, String::new()));
            let mut msg = match code {
                Some(c) => format!("the CLI exited with code {c}"),
                None => "the CLI exited".to_string(),
            };
            if !tail.trim().is_empty() {
                msg.push_str(": ");
                msg.push_str(tail.trim());
            }
            self.finish_turn(
                sess,
                &turn,
                TurnStatus::Failed,
                Some(Failure::new(FailureClass::Crashed, msg)),
                None,
            );
        }
    }

    async fn on_driver_event(self: &Arc<Self>, sess: &Arc<Sess>, generation: u64, ev: DriverEvent) {
        let (turn, interrupting) = {
            let mut rt = sess.rt();
            if rt.generation != generation {
                return;
            }
            rt.last_activity = Some(Instant::now());
            (rt.current.clone(), rt.interrupting)
        };
        let id = &sess.id;
        let t = turn.as_ref();
        if t.is_some()
            && matches!(
                ev,
                DriverEvent::ItemStarted(_)
                    | DriverEvent::ItemCompleted(_)
                    | DriverEvent::TurnEnded { .. }
            )
        {
            // Every `init` comes before this. From here on a mode follows from what the turn does.
            sess.rt().at_most = None;
        }
        match ev {
            DriverEvent::Native { native_id, model } => {
                let stored = self.store().get_session(id).ok().flatten();
                let continued = stored.as_ref().is_some_and(|s| s.continued);
                let known = stored.and_then(|s| s.native_id);
                if continued && known.as_deref() != Some(native_id.as_str()) {
                    self.lose_continued(sess, &native_id).await;
                    return;
                }
                if known.as_deref() != Some(native_id.as_str())
                    && self
                        .store()
                        .set_native(id, &native_id, model.as_deref())
                        .is_ok()
                {
                    self.emit(id, t, EventBody::SessionNative { native_id, model });
                }
            }
            DriverEvent::TurnBegan => self.adopt_turn(sess),
            // `install` hands the process over before an event gets here.
            DriverEvent::Cleared { .. } => {}
            DriverEvent::NotCleared { message } => {
                let clearing = sess.rt().clearing.take();
                if let Some(c) = clearing {
                    if let Some(mode) = c.reported {
                        self.follow_mode(sess, mode, true).await;
                    }
                    let _ = c.done.send(Err(message));
                }
            }
            DriverEvent::BackgroundTasks(n) => sess.rt().background = n,
            DriverEvent::PermissionMode(mode) => self.follow_mode(sess, mode, false).await,
            DriverEvent::Configured { key, result } => {
                let result = self.went_back(sess, &key, result);
                let stored = result.and_then(|setting| {
                    self.record_setting(id, setting)
                        .map_err(|e| Failure::new(FailureClass::ProviderError, e.to_string()))
                });
                if let Err(f) = &stored {
                    eprintln!("auriga: a setting of {id} did not change: {f}");
                }
                if let Some(done) = sess.rt().configuring.remove(&key) {
                    let _ = done.send(stored);
                }
            }
            DriverEvent::ItemStarted(item) => {
                self.emit(id, t, EventBody::ItemStarted { item });
            }
            DriverEvent::ItemDelta {
                item_id,
                field,
                delta,
            } => {
                self.emit(
                    id,
                    t,
                    EventBody::ItemDelta {
                        item_id,
                        field,
                        delta,
                    },
                );
            }
            DriverEvent::ItemUpdated(item) => {
                self.emit(id, t, EventBody::ItemUpdated { item });
            }
            DriverEvent::ItemCompleted(mut item) => {
                if sess.rt().declined.remove(&item.id) {
                    item.status = ItemStatus::Declined;
                }
                self.emit(id, t, EventBody::ItemCompleted { item });
            }
            DriverEvent::Request { key, ask } => {
                self.open_request(sess, generation, turn, key, ask).await
            }
            DriverEvent::RequestCancelled { key } => {
                let rid = sess.rt().pending.remove(&key);
                if let Some(rid) = rid {
                    self.cancel_request(&rid);
                    self.settle_state(sess);
                }
            }
            DriverEvent::TurnEnded {
                status,
                failure,
                usage,
            } => {
                if let Some(turn) = turn {
                    let strict = sess.rt().owner.is_some();
                    let (status, failure) =
                        if !strict && interrupting && status != TurnStatus::Completed {
                            (TurnStatus::Interrupted, None)
                        } else {
                            (status, failure)
                        };
                    if strict
                        && matches!(status, TurnStatus::Completed | TurnStatus::Interrupted)
                        && failure.is_none()
                        && let Err(e) = self.complete_history(sess, generation, &turn, status).await
                    {
                        self.finish_turn(
                            sess,
                            &turn,
                            TurnStatus::Failed,
                            Some(Failure::new(
                                FailureClass::ResumeLost,
                                format!("strict completion unverified: {e}"),
                            )),
                            usage,
                        );
                        return;
                    }
                    self.finish_turn(sess, &turn, status, failure, usage);
                }
            }
            DriverEvent::Notice {
                level,
                code,
                message,
            } => self.notice(id, t, level, &code, message),
            DriverEvent::Exited { code, stderr_tail } => {
                self.on_exit(sess, generation, Some((code, stderr_tail)))
                    .await;
            }
        }
    }

    // ---- requests ----

    async fn open_request(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        generation: u64,
        turn: Option<TurnId>,
        key: String,
        ask: Ask,
    ) {
        let Ok(info) = self.info(&sess.id) else {
            return;
        };
        let effective = policy::effective(&info.policy);
        let auto = policy::auto_decision(&effective, &ask, Path::new(&info.cwd));
        let options = match &ask {
            Ask::Approval(_) => DecisionKind::APPROVAL.to_vec(),
            Ask::Question(_) => DecisionKind::QUESTION.to_vec(),
        };
        let rid: RequestId = clock::new_id("req").into();
        let mut request = Request {
            request_id: rid.clone(),
            state: RequestState::Pending,
            options,
            ask,
            decision: None,
            answered_by: None,
        };
        let now = clock::now();
        if let Err(e) =
            self.store()
                .insert_request(&sess.id, turn.as_ref(), &key, generation, &request, &now)
        {
            eprintln!("auriga: failed to store request: {e}");
        }
        if let Some(decision) = auto {
            // Answered by policy: recorded for audit, never shown as pending.
            let res = {
                let mut live = sess.live.lock().await;
                match live.as_mut() {
                    Some(l) => l.respond(&key, &decision).await,
                    None => Err(Failure::new(FailureClass::Crashed, "process gone")),
                }
            };
            request.state = if res.is_ok() {
                RequestState::Answered
            } else {
                RequestState::Cancelled
            };
            request.decision = Some(decision);
            request.answered_by = Some("policy".into());
            let _ = self.store().resolve_request(&request, &now);
            let status = if res.is_ok() {
                ItemStatus::Completed
            } else {
                ItemStatus::Cancelled
            };
            self.emit(
                &sess.id,
                turn.as_ref(),
                EventBody::ItemCompleted {
                    item: Item::new(rid.as_str(), status, ItemBody::Request(Box::new(request))),
                },
            );
            return;
        }
        sess.rt().pending.insert(key, rid.clone());
        self.emit(
            &sess.id,
            turn.as_ref(),
            EventBody::ItemStarted {
                item: Item::new(
                    rid.as_str(),
                    ItemStatus::InProgress,
                    ItemBody::Request(Box::new(request)),
                ),
            },
        );
        self.set_state(&sess.id, SessionState::NeedsYou, None);
    }

    async fn respond(
        &self,
        rid: &RequestId,
        decision: Decision,
        by: Option<String>,
    ) -> Result<RespondResult> {
        let stored = self
            .store()
            .get_request(rid)?
            .ok_or_else(|| CoreError::NotFound(format!("unknown request {rid}")))?;
        if stored.request.state != RequestState::Pending {
            return Err(CoreError::StaleRequest(format!(
                "request {rid} is already {}",
                stored.request.state.as_str()
            )));
        }
        if !stored.request.options.contains(&decision.kind()) {
            return Err(CoreError::InvalidParams(format!(
                "request {rid} does not accept {:?}",
                decision.kind()
            )));
        }
        let sess = self.sess(&stored.session)?;
        let strict = sess.rt().owner.is_some();
        if strict {
            let info = self.info(&stored.session)?;
            self.verify_live_binding(&info)?;
            if !info.history_commitment.is_some_and(|h| h.pending) {
                return Err(CoreError::StaleRequest(
                    "no strict turn awaiting approval".into(),
                ));
            }
        }
        {
            // Claim the request atomically: only the first answer to the current one lands.
            let mut rt = sess.rt();
            let current = rt.generation == stored.generation
                && rt.pending.get(&stored.native_key) == Some(rid)
                && (!strict || (rt.is_live && rt.current.is_some() && rt.current == stored.turn));
            if !current {
                return Err(CoreError::StaleRequest(format!(
                    "request {rid} is no longer pending"
                )));
            }
            rt.pending.remove(&stored.native_key);
            if matches!(
                decision,
                Decision::Deny { .. } | Decision::DenyAndStop { .. }
            ) && let Ask::Approval(a) = &stored.request.ask
                && let Some(item) = &a.item_id
            {
                rt.declined.insert(item.clone());
            }
            if matches!(decision, Decision::DenyAndStop { .. }) {
                rt.interrupting = true;
                let dropped: Vec<(TurnId, Input)> = rt.queue.drain(..).collect();
                drop(rt);
                self.drop_queued(&stored.session, dropped);
            }
        }
        let res = {
            let mut live = sess.live.lock().await;
            match live.as_mut() {
                Some(l) if sess.rt().generation == stored.generation => {
                    l.respond(&stored.native_key, &decision).await
                }
                Some(_) => Err(Failure::new(
                    FailureClass::ResumeLost,
                    "approval writer changed",
                )),
                None => Err(Failure::new(
                    FailureClass::Crashed,
                    "the CLI process is gone",
                )),
            }
        };
        if let Err(f) = res {
            self.cancel_request(rid);
            return Err(CoreError::StaleRequest(format!(
                "request {rid} can no longer be answered: {f}"
            )));
        }
        let request = self.resolve(&stored, RequestState::Answered, Some(decision), by);
        self.settle_state(&sess);
        Ok(RespondResult { request })
    }

    /// Back to `working` once nothing is pending.
    fn settle_state(&self, sess: &Arc<Sess>) {
        let working = {
            let rt = sess.rt();
            rt.pending.is_empty() && rt.current.is_some()
        };
        if working {
            self.set_state(&sess.id, SessionState::Working, None);
        }
    }

    fn withdraw(&self, sess: &Arc<Sess>, asked: Vec<RequestId>) {
        if asked.is_empty() {
            return;
        }
        for rid in &asked {
            self.cancel_request(rid);
        }
        self.set_state(&sess.id, SessionState::Idle, None);
    }

    fn cancel_request(&self, rid: &RequestId) {
        let stored = self.store().get_request(rid).ok().flatten();
        if let Some(stored) = stored.filter(|s| s.request.state == RequestState::Pending) {
            self.resolve(
                &stored,
                RequestState::Cancelled,
                None,
                Some("auriga".into()),
            );
        }
    }

    fn resolve(
        &self,
        stored: &StoredRequest,
        state: RequestState,
        decision: Option<Decision>,
        by: Option<String>,
    ) -> Request {
        let mut request = stored.request.clone();
        request.state = state;
        request.decision = decision;
        request.answered_by = by;
        let _ = self.store().resolve_request(&request, &clock::now());
        let status = match state {
            RequestState::Answered => ItemStatus::Completed,
            _ => ItemStatus::Cancelled,
        };
        self.emit(
            &stored.session,
            stored.turn.as_ref(),
            EventBody::ItemCompleted {
                item: Item::new(
                    request.request_id.as_str(),
                    status,
                    ItemBody::Request(Box::new(request.clone())),
                ),
            },
        );
        request
    }

    fn drop_queued(&self, session: &SessionId, dropped: Vec<(TurnId, Input)>) {
        for (t, _) in dropped {
            let f = Failure::new(
                FailureClass::Cancelled,
                "dropped from the queue by an interrupt",
            );
            let _ = self
                .store()
                .set_turn_status(&t, "interrupted", Some(&f), Some(&clock::now()));
            self.emit(
                session,
                Some(&t),
                EventBody::TurnTerminal {
                    status: TurnStatus::Interrupted,
                    failure: Some(f),
                    usage: None,
                },
            );
        }
    }

    /// Stop the running turn: drop the queue, withdraw pending requests, ask the CLI to stop,
    /// and kill it if it does not within `interrupt_timeout`.
    async fn interrupt(self: &Arc<Self>, sess: &Arc<Sess>) -> Result<bool> {
        self.interrupt_checked(sess, None).await
    }

    async fn interrupt_checked(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        expected: Option<&TurnId>,
    ) -> Result<bool> {
        let (turn, dropped, pending) = {
            let mut rt = sess.rt();
            if let Some(expected) = expected
                && (rt.current.as_ref() != Some(expected) || !rt.is_live || rt.interrupting)
            {
                return Err(CoreError::InvalidState(
                    "turn is no longer interruptible".into(),
                ));
            }
            let Some(turn) = rt.current.clone() else {
                return Ok(false);
            };
            rt.interrupting = true;
            let dropped: Vec<(TurnId, Input)> = rt.queue.drain(..).collect();
            let pending: Vec<(String, RequestId)> = rt.pending.drain().collect();
            (turn, dropped, pending)
        };
        self.drop_queued(&sess.id, dropped);
        // Withdraw pending requests first, so their end precedes the turn's.
        for (_, rid) in &pending {
            self.cancel_request(rid);
        }
        let stop = Decision::DenyAndStop {
            message: Some("Interrupted by the user.".into()),
        };
        let ok = {
            let mut live = sess.live.lock().await;
            match live.as_mut() {
                Some(l) => {
                    for (key, _) in &pending {
                        let _ = l.respond(key, &stop).await;
                    }
                    matches!(
                        tokio::time::timeout(self.cfg.interrupt_timeout, l.interrupt()).await,
                        Ok(Ok(()))
                    )
                }
                None => false,
            }
        };
        let live = sess.rt().is_live;
        if !live {
            self.finish_turn(sess, &turn, TurnStatus::Interrupted, None, None);
            return Ok(true);
        }
        if !ok {
            self.stop_process(sess, None).await;
            self.finish_turn(sess, &turn, TurnStatus::Interrupted, None, None);
            return Ok(true);
        }
        // The CLI acknowledged; its turn end follows. Kill it if it never comes.
        // A resolved interrupt must not retain an old manager and its advisory
        // lock throughout the timeout after shutdown.
        let inner = Arc::downgrade(self);
        let sess = Arc::downgrade(sess);
        let wait = self.cfg.interrupt_timeout;
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let (Some(inner), Some(sess)) = (inner.upgrade(), sess.upgrade()) else {
                return;
            };
            let _gate = sess.lifecycle.lock().await;
            if sess.rt().current.as_ref() == Some(&turn) {
                inner.stop_process(&sess, None).await;
                inner.finish_turn(&sess, &turn, TurnStatus::Interrupted, None, None);
            }
        });
        Ok(true)
    }

    // ---- events ----

    fn subscribe(
        self: &Arc<Self>,
        filter: EventFilter,
        after: Option<u64>,
    ) -> Result<(u64, mpsc::Receiver<Event>)> {
        let mut live = self.tx.subscribe();
        let hi = self.store().max_cursor()?;
        let (tx, rx) = mpsc::channel(1024);
        // An idle listener must not retain the manager, its own broadcast
        // sender and every strict thread lock after shutdown.
        let inner = Arc::downgrade(self);
        let wanted = move |e: &Event| {
            (filter.sessions.is_empty() || filter.sessions.contains(&e.session))
                && (filter.types.is_empty() || filter.types.iter().any(|t| t == e.body.type_name()))
        };
        tokio::spawn(async move {
            let mut last = match after {
                Some(after) => {
                    let Some(inner) = inner.upgrade() else { return };
                    if !inner.replay(after, hi, &wanted, &tx).await {
                        return;
                    }
                    hi
                }
                None => hi,
            };
            loop {
                let event = tokio::select! {
                    _ = tx.closed() => return,
                    event = live.recv() => event,
                };
                match event {
                    Ok(e) => {
                        if e.cursor <= last {
                            continue;
                        }
                        last = e.cursor;
                        if wanted(&e) && tx.send(e).await.is_err() {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let Some(inner) = inner.upgrade() else { return };
                        let now = inner.store().max_cursor().unwrap_or(last);
                        if !inner.replay(last, now, &wanted, &tx).await {
                            return;
                        }
                        last = now;
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        });
        Ok((hi, rx))
    }

    /// Send stored events in `(after, upto]` that pass `wanted`. False if the receiver is gone.
    async fn replay(
        &self,
        after: u64,
        upto: u64,
        wanted: &(impl Fn(&Event) -> bool + Send + Sync),
        tx: &mpsc::Sender<Event>,
    ) -> bool {
        let mut last = after;
        while last < upto {
            let page = match self.store().events_between(last, upto, &[], 1000) {
                Ok(p) => p,
                Err(_) => return true,
            };
            let Some(end) = page.last().map(|e| e.cursor) else {
                break;
            };
            last = end;
            for e in page {
                if wanted(&e) && tx.send(e).await.is_err() {
                    return false;
                }
            }
        }
        true
    }

    // ---- startup ----

    /// A previous daemon's children died with it: end their turns, cancel their requests,
    /// and leave every session resumable.
    fn recover(&self) -> Result<()> {
        let ids = self
            .store()
            .sessions_in_states(&[SessionState::Working, SessionState::NeedsYou])?;
        for id in ids {
            let pending = self.store().pending_requests(&id)?;
            for r in pending {
                self.resolve(&r, RequestState::Cancelled, None, Some("auriga".into()));
            }
            let open = self.store().open_turns(&id)?;
            for (turn, status) in open {
                let f = Failure::new(
                    FailureClass::Crashed,
                    "aurigad restarted while the turn was running",
                );
                let _ = self.store().set_turn_status(
                    &turn,
                    "interrupted",
                    Some(&f),
                    Some(&clock::now()),
                );
                if status == "running" {
                    self.emit(
                        &id,
                        Some(&turn),
                        EventBody::TurnTerminal {
                            status: TurnStatus::Interrupted,
                            failure: Some(f),
                            usage: None,
                        },
                    );
                }
            }
            self.notice(
                &id,
                None,
                NoticeLevel::Warning,
                "daemon_restarted",
                if self.info(&id)?.strict_resume {
                    "Daemon restarted during a strict turn. Check history evidence before continuing. No input was retried."
                } else {
                    "aurigad restarted; the running turn was stopped. The session resumes on the next turn."
                }.into(),
            );
            self.set_state(&id, SessionState::Idle, None);
        }
        Ok(())
    }
}
