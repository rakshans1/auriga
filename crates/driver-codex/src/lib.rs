//! auriga's driver for the `codex` CLI.
//!
//! One `codex app-server` process per account (`CODEX_HOME`), shared by that account's sessions;
//! each session is one codex thread on it. JSON-RPC 2.0 over stdio: `initialize`, then
//! `thread/start` or `thread/resume`, `turn/start`, `turn/steer`, `turn/interrupt`; codex streams
//! `item/*` and `turn/*` notifications and asks for approval with server requests
//! (`item/commandExecution/requestApproval`, `item/fileChange/requestApproval`, …) that auriga
//! answers. Shapes verified against codex-cli 0.167.0; recordings in `fixtures/codex/<version>/`.

mod history;
pub mod mapper;
mod server;
mod source_policy;
mod strict;

use async_trait::async_trait;
use auriga_core::env::which;
use auriga_core::{Driver, DriverEvent, Live, Opened, ProbeSpec, SessionSpec};
use auriga_protocol::rpc::{Probe, ProviderInfo};
use auriga_protocol::*;
use mapper::{Mapper, Pending};
use serde_json::{Value, json};
use server::{Incoming, Pool, Server};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

pub const PROVIDER: &str = "codex";
const CLOSE_TIMEOUT: Duration = Duration::from_secs(3);

/// The codex driver. `bin` overrides the `codex` found on the login PATH.
#[derive(Default)]
pub struct CodexDriver {
    bin: Option<PathBuf>,
    pool: Arc<Pool>,
}

impl CodexDriver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_bin(bin: impl Into<PathBuf>) -> Self {
        Self {
            bin: Some(bin.into()),
            pool: Arc::default(),
        }
    }

    /// How many app-server processes this driver runs right now.
    pub async fn live_servers(&self) -> usize {
        self.pool.live().await
    }

    fn resolve(&self, path: &str) -> Result<PathBuf, Failure> {
        match &self.bin {
            Some(b) => Ok(b.clone()),
            None => which("codex", path).ok_or_else(|| {
                Failure::new(
                    FailureClass::NotInstalled,
                    "codex is not on the login shell's PATH",
                )
            }),
        }
    }

    async fn server(
        &self,
        account: &rpc::Account,
        env: BTreeMap<String, String>,
    ) -> Result<Arc<Server>, Failure> {
        let env = account_env(account, env);
        let bin = self.resolve(env.get("PATH").map(String::as_str).unwrap_or_default())?;
        let keys = env.keys().any(|k| auriga_core::env::is_api_key_var(k));
        let key = format!(
            "{}|{}|{keys}",
            account.id,
            account.dir.as_deref().unwrap_or("")
        );
        self.pool.get(&key, &bin, &env).await
    }
}

/// `CODEX_HOME` for a non-default account. As frnk does, its state DB stays in the default
/// home (`CODEX_SQLITE_HOME`): a fresh per-account state DB times out backfilling. The default
/// account removes both, so a stray inherited `CODEX_HOME` cannot redirect it.
fn account_env(
    account: &rpc::Account,
    mut env: BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    match &account.dir {
        Some(dir) => {
            env.insert("CODEX_HOME".into(), dir.clone());
            if let Some(home) = env.get("HOME").cloned() {
                env.insert("CODEX_SQLITE_HOME".into(), format!("{home}/.codex"));
            }
        }
        None => {
            env.remove("CODEX_HOME");
            env.remove("CODEX_SQLITE_HOME");
        }
    }
    env
}

/// codex `approvalPolicy` for an auriga mode. Never `never`: it rejects silently. `untrusted`
/// asks before every command codex does not know to be read-only and before every patch, so
/// auriga's policy (and `always_ask`) sees them; `auto` lets codex run what its sandbox allows.
pub fn approval_policy(mode: PolicyMode) -> &'static str {
    match mode {
        PolicyMode::Auto => "on-request",
        PolicyMode::Ask | PolicyMode::AutoEdits | PolicyMode::Full => "untrusted",
    }
}

/// codex `sandbox` mode (thread/start, thread/resume).
pub fn sandbox_mode(mode: PolicyMode) -> &'static str {
    match mode {
        PolicyMode::Full => "danger-full-access",
        _ => "workspace-write",
    }
}

/// codex `sandboxPolicy` (turn/start). `allow_dirs` become writable roots. In `auto` the sandbox
/// has no network, so a command that would publish (`git push`) cannot run without an escalation
/// request, which `always_ask` then holds for a person.
pub fn sandbox_policy(policy: &Policy) -> Value {
    match policy.mode {
        PolicyMode::Full => json!({ "type": "dangerFullAccess" }),
        mode => json!({
            "type": "workspaceWrite",
            "writableRoots": policy.allow_dirs,
            "networkAccess": policy.network && mode != PolicyMode::Auto,
            "excludeTmpdirEnvVar": false,
            "excludeSlashTmp": false,
        }),
    }
}

/// Config overrides for the thread: `network: false` turns codex's web search off.
pub fn thread_config(policy: &Policy) -> Value {
    if policy.network {
        Value::Null
    } else {
        json!({ "web_search": "disabled" })
    }
}

/// `thread/start` params (and, with `threadId`, `thread/resume`).
pub fn thread_params(spec: &SessionSpec) -> Value {
    let mut p = json!({
        "cwd": spec.cwd,
        "approvalPolicy": approval_policy(spec.policy.mode),
        "sandbox": sandbox_mode(spec.policy.mode),
    });
    if let Some(m) = &spec.model {
        p["model"] = json!(m);
    }
    let config = thread_config(&spec.policy);
    if !config.is_null() {
        p["config"] = config;
    }
    if let Some(id) = &spec.resume {
        p["threadId"] = json!(id);
        p["excludeTurns"] = json!(true);
    }
    p
}

/// The per-turn overrides every `turn/start` carries.
pub fn turn_overrides(spec: &SessionSpec) -> Value {
    let mut p = json!({
        "approvalPolicy": approval_policy(spec.policy.mode),
        "sandboxPolicy": sandbox_policy(&spec.policy),
    });
    if let Some(m) = &spec.model {
        p["model"] = json!(m);
    }
    if let Some(e) = &spec.effort {
        p["effort"] = json!(e);
    }
    p
}

/// Build a turn from a snapshot. The CLI must never reopen an attachment path.
pub fn turn_input(input: &Input) -> Result<Value, Failure> {
    auriga_core::images::validate_inline(input)?;
    let mut items = vec![json!({ "type": "text", "text": input.text, "text_elements": [] })];
    for image in &input.images {
        let data = image
            .data
            .as_deref()
            .ok_or_else(|| Failure::new(FailureClass::ProviderError, "missing image data"))?;
        let url = format!("data:{};base64,{data}", image.media_type);
        items.push(json!({ "type": "image", "url": url }));
    }
    Ok(Value::Array(items))
}

/// A probe from `account/read`, `model/list` and `account/rateLimits/read` results.
pub fn probe_from(
    account_id: AccountId,
    version: Option<String>,
    account: &Value,
    models: Option<&Value>,
    limits: Option<&Value>,
) -> Probe {
    let acc = account.get("account").filter(|a| !a.is_null());
    let s = |k: &str| acc.and_then(|a| a.get(k)).and_then(Value::as_str);
    let kind = s("type");
    let signed_in = acc.is_some();
    Probe {
        provider: PROVIDER.into(),
        account: account_id,
        signed_in,
        version,
        plan: s("planType").map(str::to_owned),
        email: s("email").map(str::to_owned),
        organization: s("workspaceName").map(str::to_owned),
        api_key_source: Some(match kind {
            Some("apiKey") => "apiKey".into(),
            Some("chatgpt") | None => "none".into(),
            Some(other) => other.to_owned(),
        }),
        models: models
            .and_then(|m| m.get("data"))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|m| m.get("hidden").and_then(Value::as_bool) != Some(true))
            .filter_map(|m| m.get("id").and_then(Value::as_str).map(str::to_owned))
            .collect(),
        limits: limits
            .and_then(|l| l.get("rateLimits"))
            .and_then(mapper::rate_limit),
        failure: (!signed_in).then(|| {
            Failure::new(
                FailureClass::Auth,
                "codex is not signed in; run `codex login`",
            )
        }),
    }
}

#[async_trait]
impl Driver for CodexDriver {
    fn supports_images(&self) -> bool {
        true
    }

    fn provider(&self) -> ProviderId {
        PROVIDER.into()
    }

    async fn detect(&self, path: &str) -> ProviderInfo {
        let bin = self.resolve(path).ok();
        let version = match &bin {
            Some(b) => {
                let out = tokio::time::timeout(
                    Duration::from_secs(10),
                    tokio::process::Command::new(b)
                        .arg("--version")
                        .kill_on_drop(true)
                        .output(),
                )
                .await;
                match out {
                    // `codex-cli 0.167.0`
                    Ok(Ok(o)) if o.status.success() => String::from_utf8_lossy(&o.stdout)
                        .split_whitespace()
                        .last()
                        .map(str::to_owned),
                    _ => None,
                }
            }
            None => None,
        };
        ProviderInfo {
            id: PROVIDER.into(),
            installed: bin.is_some() && version.is_some(),
            version,
            path: bin.map(|b| b.display().to_string()),
            supported: true,
        }
    }

    async fn probe(&self, spec: ProbeSpec) -> Result<Probe, Failure> {
        let server = self.server(&spec.account, spec.env).await?;
        let account = server.call("account/read", json!({})).await?;
        let models = server.call("model/list", json!({})).await.ok();
        let limits = if account.get("account").is_some_and(|a| !a.is_null()) {
            server
                .call("account/rateLimits/read", Value::Null)
                .await
                .ok()
        } else {
            None
        };
        Ok(probe_from(
            spec.account.id,
            server.version.clone(),
            &account,
            models.as_ref(),
            limits.as_ref(),
        ))
    }

    fn supports_strict_resume(&self) -> bool {
        true
    }

    async fn open_strict(
        &self,
        spec: SessionSpec,
        check: auriga_core::StrictCheck,
    ) -> Result<auriga_core::StrictOpened, Failure> {
        strict::open(self, spec, check).await
    }

    async fn open(&self, spec: SessionSpec) -> Result<Opened, Failure> {
        let server = self.server(&spec.account, spec.env.clone()).await?;
        let (route_tx, route_rx) = mpsc::unbounded_channel();
        let params = thread_params(&spec);
        let result = match &spec.resume {
            Some(id) => {
                server.register(id, route_tx.clone())?;
                match server.request("thread/resume", params).await? {
                    Ok(r) => r,
                    Err(e) => {
                        server.unregister(id);
                        let mut f = mapper::classify_error(&e.message, None, None);
                        if f.class != FailureClass::ResumeLost && e.message.contains(id.as_str()) {
                            f.class = FailureClass::ResumeLost;
                            f.retryable = false;
                        }
                        return Err(f);
                    }
                }
            }
            None => server.call("thread/start", params).await?,
        };
        let thread = result
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Failure::new(FailureClass::ProviderError, "codex returned no thread id")
            })?
            .to_owned();
        if spec.resume.as_deref() != Some(thread.as_str()) {
            if let Some(id) = &spec.resume {
                server.unregister(id);
            }
            server.register(&thread, route_tx)?;
        }
        let model = result
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned);

        Ok(attach(&spec, server, thread, model, route_rx, None))
    }
}

fn attach(
    spec: &SessionSpec,
    server: Arc<Server>,
    thread: String,
    model: Option<String>,
    route_rx: mpsc::UnboundedReceiver<Incoming>,
    binding: Option<strict::Binding>,
) -> Opened {
    let mut overrides = turn_overrides(spec);
    if binding
        .as_ref()
        .is_some_and(|b| b.check.source_policy.is_some())
    {
        strict::read_only_params(&mut overrides, true);
    }
    let mut m = Mapper::new(&spec.cwd, spec.policy.allow_dirs.clone());
    m.set_model(model.clone());
    let mapper = Arc::new(Mutex::new(m));
    let pending: Arc<Mutex<HashMap<String, (Value, Pending)>>> = Arc::default();
    let (tx, rx) = mpsc::unbounded_channel();
    let _ = tx.send(DriverEvent::Native {
        native_id: thread.clone(),
        model,
    });
    tokio::spawn(route(
        route_rx,
        tx,
        server.clone(),
        mapper.clone(),
        pending.clone(),
        binding.as_ref().map(|b| b.observed.clone()),
    ));
    Opened {
        live: Box::new(CodexLive {
            binding,
            server,
            thread,
            overrides,
            mapper,
            pending,
        }),
        events: rx,
    }
}

/// One session's loop: codex messages for its thread → driver events.
async fn route(
    mut rx: mpsc::UnboundedReceiver<Incoming>,
    tx: mpsc::UnboundedSender<DriverEvent>,
    server: Arc<Server>,
    mapper: Arc<Mutex<Mapper>>,
    pending: Arc<Mutex<HashMap<String, (Value, Pending)>>>,
    observed: Option<Arc<Mutex<history::Observed>>>,
) {
    // Holding the server here would keep it alive after close; the Live owns it.
    let server = Arc::downgrade(&server);
    while let Some(inc) = rx.recv().await {
        let events = match inc {
            Incoming::Notification(method, params) => {
                if let Some(observed) = &observed {
                    observed
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .notification(&method, &params);
                }
                if method == "serverRequest/resolved"
                    && let Some(id) = params.get("requestId")
                {
                    // codex withdrew (or someone else answered) a request.
                    let key = id.to_string();
                    let was = pending
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&key);
                    if was.is_some() {
                        vec![DriverEvent::RequestCancelled { key }]
                    } else {
                        Vec::new()
                    }
                } else {
                    mapper
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .on_notification(&method, &params)
                }
            }
            Incoming::RateLimits(rl) => mapper
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .on_rate_limits(&rl),
            Incoming::Request { id, method, params } => {
                let mapped = mapper
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .on_request(&method, &params);
                match mapped {
                    Some((ask, p)) => {
                        let key = id.to_string();
                        pending
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(key.clone(), (id, p));
                        vec![DriverEvent::Request { key, ask }]
                    }
                    None => {
                        if let Some(s) = server.upgrade() {
                            let _ = s.reply_error(&id, &format!("auriga does not handle {method}"));
                        }
                        Vec::new()
                    }
                }
            }
            Incoming::Exited { code, stderr_tail } => {
                let _ = tx.send(DriverEvent::Exited { code, stderr_tail });
                return;
            }
        };
        for e in events {
            if tx.send(e).is_err() {
                return;
            }
        }
    }
    // The route was dropped (session closed).
    let _ = tx.send(DriverEvent::Exited {
        code: None,
        stderr_tail: String::new(),
    });
}

struct CodexLive {
    binding: Option<strict::Binding>,
    server: Arc<Server>,
    thread: String,
    overrides: Value,
    mapper: Arc<Mutex<Mapper>>,
    pending: Arc<Mutex<HashMap<String, (Value, Pending)>>>,
}

impl CodexLive {
    // Direct Live callers bypass the manager. Reject unsupported content before
    // touching the text-only history or marking an in-flight steer.
    async fn prepare_input(&self, input: &Input) -> Result<Value, Failure> {
        if input.images.is_empty() {
            return turn_input(input);
        }
        if self.binding.is_some() {
            return Err(Failure::new(
                FailureClass::ProviderError,
                "strict Codex history verification supports text inputs only",
            ));
        }
        let input = input.clone();
        tokio::task::spawn_blocking(move || turn_input(&input))
            .await
            .map_err(|_| Failure::new(FailureClass::ProviderError, "image validation failed"))?
    }

    fn current_turn(&self) -> Option<String> {
        self.mapper
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .turn()
            .map(str::to_owned)
    }

    async fn interrupt_turn(&self) -> Result<(), Failure> {
        let Some(turn) = self.current_turn() else {
            return Ok(());
        };
        if let Some(binding) = &self.binding {
            binding
                .observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .verify_active(&turn)?;
        }
        match self
            .server
            .request(
                "turn/interrupt",
                json!({ "threadId": self.thread, "turnId": turn }),
            )
            .await?
        {
            Ok(_) => Ok(()),
            // The turn ended on its own meanwhile; its turn/completed is on the way.
            Err(e) if e.message.contains("no active turn") => Ok(()),
            Err(e) => Err(Failure::new(FailureClass::ProviderError, e.message)),
        }
    }
}

#[async_trait]
impl Live for CodexLive {
    async fn verify_history(&mut self, previous: &HistoryCommitment) -> Result<(), Failure> {
        let binding = self
            .binding
            .as_ref()
            .ok_or_else(|| strict::lost("not a strict Codex thread"))?;
        binding
            .verify(&self.server, previous, None)
            .await
            .map(|_| ())
    }

    async fn history_checkpoint(
        &mut self,
        previous: &HistoryCommitment,
        status: TurnStatus,
    ) -> Result<HistoryCommitment, Failure> {
        let binding = self
            .binding
            .as_ref()
            .ok_or_else(|| strict::lost("not a strict Codex thread"))?;
        let turn = std::mem::take(&mut *binding.observed.lock().unwrap_or_else(|e| e.into_inner()));
        turn.verify_terminal(status)?;
        binding.verify(&self.server, previous, Some(turn)).await
    }

    async fn start(&mut self, input: &Input) -> Result<(), Failure> {
        let mut params = self.overrides.clone();
        params["threadId"] = json!(self.thread);
        params["input"] = self.prepare_input(input).await?;
        if let Some(binding) = &self.binding {
            binding
                .observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .input(&input.text);
        }
        let r = self.server.call("turn/start", params).await?;
        if let Some(binding) = &self.binding {
            let id = strict::reported(&r["turn"]["id"])?;
            // Keep the start reply from resurrecting an already-finished
            // turn if its terminal notification arrived first.
            let mut observed = binding.observed.lock().unwrap_or_else(|e| e.into_inner());
            observed.started(id);
            if observed.verify_active(id).is_ok() {
                self.mapper
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .turn_started(id);
            }
        } else if let Some(id) = r.pointer("/turn/id").and_then(Value::as_str) {
            self.mapper
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .turn_started(id);
        }
        Ok(())
    }

    async fn steer(&mut self, input: &Input) -> Result<(), Failure> {
        let turn = self
            .current_turn()
            .ok_or_else(|| Failure::new(FailureClass::ProviderError, "no running codex turn"))?;
        let items = self.prepare_input(input).await?;
        if let Some(binding) = &self.binding {
            binding
                .observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .steering(&turn)?;
        }
        let reply = self
            .server
            .call(
                "turn/steer",
                json!({ "threadId": self.thread, "expectedTurnId": turn, "input": items }),
            )
            .await?;
        if let Some(binding) = &self.binding {
            binding
                .observed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .steered(&turn, &reply, &input.text)?;
        }
        Ok(())
    }

    async fn interrupt(&mut self) -> Result<(), Failure> {
        self.interrupt_turn().await
    }

    async fn respond(&mut self, key: &str, decision: &Decision) -> Result<(), Failure> {
        let (id, p) = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key)
            .ok_or_else(|| {
                Failure::new(
                    FailureClass::ProviderError,
                    format!("no pending codex request {key}"),
                )
            })?;
        self.server.reply(&id, mapper::response(&p, decision))?;
        if matches!(decision, Decision::DenyAndStop { .. }) && !p.cancels_turn() {
            self.interrupt_turn().await?;
        }
        Ok(())
    }

    async fn close(self: Box<Self>) -> Result<(), Failure> {
        let interrupted = tokio::time::timeout(CLOSE_TIMEOUT, self.interrupt_turn()).await;
        let unsubscribed = tokio::time::timeout(
            CLOSE_TIMEOUT,
            self.server
                .request("thread/unsubscribe", json!({ "threadId": self.thread })),
        )
        .await;
        if self.binding.is_some() {
            self.server.stop_exclusive().await?;
            if !matches!(interrupted, Ok(Ok(())))
                || !matches!(unsubscribed, Ok(Ok(Ok(ref r))) if r["status"] == "unsubscribed")
            {
                return Err(Failure::new(
                    FailureClass::ProviderError,
                    "Codex did not confirm thread detachment",
                ));
            }
            return Ok(());
        }
        if interrupted.is_err() || unsubscribed.is_err() {
            // The server does not answer: it is wedged for every session; stop it.
            self.server.kill();
        }
        Ok(())
    }
}

impl Drop for CodexLive {
    fn drop(&mut self) {
        self.server.unregister(&self.thread);
    }
}
