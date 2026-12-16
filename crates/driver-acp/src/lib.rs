//! auriga's driver for Agent Client Protocol agents: agy (`agy acp`), grok
//! (`grok agent stdio`), opencode (`opencode acp`), Gemini CLI, or any agent launched as
//! `bin args…` that speaks ACP on stdio.
//!
//! One process per session. `initialize` (no fs/terminal client capabilities: the agent does
//! its own file I/O and commands), then `session/new` or `session/load` for a resume,
//! `session/prompt` per turn, `session/cancel` to interrupt. `session/update` notifications
//! become items; `session/request_permission` becomes an approval answered with the option
//! that matches the decision. Per-agent differences live in [`agents`]. Shapes verified
//! against agy 1.4.12 and grok 1.0.70; recordings in `fixtures/acp/<agent>/<version>/`.

pub mod agents;
pub mod mapper;
pub mod probe;
pub mod rpc;

use agents::{Agent, ProbeKind, Steer};
use async_trait::async_trait;
use auriga_core::env::which;
use auriga_core::{Driver, DriverEvent, Live, Opened, ProbeSpec, SessionSpec};
use auriga_protocol::rpc::{Probe, ProviderInfo};
use auriga_protocol::*;
use mapper::{Mapper, Pending};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

const INIT_TIMEOUT: Duration = Duration::from_secs(60);
/// grok connects the user's MCP servers before answering `session/new`.
const SESSION_TIMEOUT: Duration = Duration::from_secs(90);
const PROBE_TIMEOUT: Duration = Duration::from_secs(30);

/// The driver for one ACP agent. `bin` overrides the binary found on the login PATH.
#[derive(Debug, Clone)]
pub struct AcpDriver {
    agent: Agent,
    bin: Option<PathBuf>,
}

impl AcpDriver {
    pub fn new(agent: Agent) -> Self {
        Self { agent, bin: None }
    }

    pub fn with_bin(agent: Agent, bin: impl Into<PathBuf>) -> Self {
        Self {
            agent,
            bin: Some(bin.into()),
        }
    }

    /// A driver for every known agent; `AURIGA_<ID>_BIN` overrides a binary.
    pub fn all() -> Vec<Self> {
        agents::ALL
            .iter()
            .map(|a| {
                let var = format!("AURIGA_{}_BIN", a.id.to_uppercase());
                match std::env::var_os(var) {
                    Some(b) => Self::with_bin((*a).clone(), PathBuf::from(b)),
                    None => Self::new((*a).clone()),
                }
            })
            .collect()
    }

    pub fn agent(&self) -> &Agent {
        &self.agent
    }

    fn resolve(&self, path: &str) -> Result<PathBuf, Failure> {
        match &self.bin {
            Some(b) => Ok(b.clone()),
            None => which(self.agent.bin, path).ok_or_else(|| {
                Failure::new(
                    FailureClass::NotInstalled,
                    format!("{} is not on the login shell's PATH", self.agent.bin),
                )
            }),
        }
    }

    fn env(&self, mut env: BTreeMap<String, String>, allow_keys: bool) -> BTreeMap<String, String> {
        if !allow_keys {
            for k in self.agent.strip_env {
                env.remove(*k);
            }
        }
        for (k, v) in self.agent.env {
            env.insert((*k).into(), (*v).into());
        }
        env
    }

    async fn version(&self, bin: &Path) -> Option<String> {
        let out = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new(bin)
                .arg("--version")
                .stdin(std::process::Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await;
        match out {
            Ok(Ok(o)) if o.status.success() => {
                probe::parse_version(&String::from_utf8_lossy(&o.stdout))
            }
            _ => None,
        }
    }

    /// Spawn and complete `initialize`.
    async fn handshake(
        &self,
        bin: &Path,
        args: &[String],
        cwd: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<(rpc::Conn, mpsc::UnboundedReceiver<Value>, Value), Failure> {
        let (conn, raw) = rpc::spawn(bin, args, cwd, env)?;
        let mut params = json!({
            "protocolVersion": 1,
            "clientCapabilities": {
                "fs": { "readTextFile": false, "writeTextFile": false },
                "terminal": false,
            },
            "clientInfo": { "name": "auriga", "version": env!("CARGO_PKG_VERSION") },
        });
        if let Some(meta) = self.agent.initialize_meta {
            params["_meta"] = meta();
        }
        let init = call(&conn, "initialize", params, INIT_TIMEOUT).await;
        match init {
            Ok(v) => Ok((conn, raw, v)),
            Err(mut f) => {
                let tail = conn.stderr_tail();
                if f.class == FailureClass::Crashed && !tail.trim().is_empty() {
                    let c = mapper::classify_text(tail.trim(), None);
                    if c.class != FailureClass::ProviderError {
                        f = c;
                    }
                }
                Err(f)
            }
        }
    }
}

/// A request with a timeout; agent errors and transport failures become [`Failure`]s.
async fn call(
    conn: &rpc::Conn,
    method: &str,
    params: Value,
    wait: Duration,
) -> Result<Value, Failure> {
    match tokio::time::timeout(wait, conn.request(method, params)).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(Ok(e))) => Err(mapper::classify_text(&e.text(), Some(e.code))),
        Ok(Err(Err(f))) => Err(f),
        Err(_) => Err(Failure::new(
            FailureClass::Timeout,
            format!("the agent did not answer {method} in time"),
        )),
    }
}

/// Options in `configOptions` (ACP session config), as (id, category, values).
fn config_options(session: &Value) -> Vec<(String, String, Vec<String>)> {
    session
        .get("configOptions")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|o| {
                    let s = |k: &str| {
                        o.get(k)
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned()
                    };
                    let values = o
                        .get("options")
                        .and_then(Value::as_array)
                        .map(|v| {
                            v.iter()
                                .filter_map(|x| x.get("value").and_then(Value::as_str))
                                .map(str::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    (s("id"), s("category"), values)
                })
                .collect()
        })
        .unwrap_or_default()
}

fn model_ids(session: &Value) -> Vec<String> {
    session
        .pointer("/models/availableModels")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|m| m.get("modelId").and_then(Value::as_str).map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// The `session/new`-style params.
fn session_params(cwd: &Path, policy: &Policy, init: &Value) -> Value {
    let mut p = json!({ "cwd": cwd.display().to_string(), "mcpServers": [] });
    let dirs_ok = init
        .pointer("/agentCapabilities/sessionCapabilities/additionalDirectories")
        .is_some();
    if dirs_ok && !policy.allow_dirs.is_empty() {
        p["additionalDirectories"] = json!(policy.allow_dirs);
    }
    p
}

#[async_trait]
impl Driver for AcpDriver {
    fn provider(&self) -> ProviderId {
        self.agent.provider().into()
    }

    async fn detect(&self, path: &str) -> ProviderInfo {
        let bin = self.resolve(path).ok();
        let version = match &bin {
            Some(b) => self.version(b).await,
            None => None,
        };
        ProviderInfo {
            id: self.provider(),
            installed: bin.is_some() && version.is_some(),
            version,
            path: bin.map(|b| b.display().to_string()),
            supported: true,
        }
    }

    async fn probe(&self, spec: ProbeSpec) -> Result<Probe, Failure> {
        let env = self.env(spec.env, false);
        let bin = self.resolve(env.get("PATH").map(String::as_str).unwrap_or_default())?;
        let version = self.version(&bin).await;
        let cwd = std::env::temp_dir();
        let run = |args: &'static [&'static str]| {
            let (bin, env, cwd) = (bin.clone(), env.clone(), cwd.clone());
            async move {
                let out = tokio::time::timeout(
                    PROBE_TIMEOUT,
                    tokio::process::Command::new(&bin)
                        .args(args)
                        .current_dir(&cwd)
                        .env_clear()
                        .envs(&env)
                        .stdin(std::process::Stdio::null())
                        .kill_on_drop(true)
                        .output(),
                )
                .await
                .map_err(|_| Failure::new(FailureClass::Timeout, "the probe did not finish"))?
                .map_err(|e| Failure::new(FailureClass::Crashed, e.to_string()))?;
                Ok::<String, Failure>(format!(
                    "{}\n{}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                ))
            }
        };
        let signed = match self.agent.probe {
            ProbeKind::AgyUsage => {
                probe::agy_usage(&run(&["--output-format", "json", "-p", "/usage"]).await?)
            }
            ProbeKind::GrokModels => probe::grok_models(&run(&["models"]).await?),
            ProbeKind::Initialize => {
                let args = (self.agent.args)(&Policy::ask());
                let (mut conn, _raw, _init) = self.handshake(&bin, &args, &cwd, &env).await?;
                conn.shutdown().await;
                probe::Signed {
                    signed_in: true,
                    ..Default::default()
                }
            }
        };
        Ok(Probe {
            provider: self.provider(),
            account: spec.account.id,
            signed_in: signed.signed_in,
            version,
            plan: signed.plan,
            email: None,
            organization: None,
            api_key_source: Some("none".into()),
            models: signed.models,
            limits: signed.limits,
            failure: signed.failure,
        })
    }

    async fn open(&self, spec: SessionSpec) -> Result<Opened, Failure> {
        let env = self.env(spec.env.clone(), spec.policy.allow_api_keys);
        let bin = self.resolve(env.get("PATH").map(String::as_str).unwrap_or_default())?;
        let args = (self.agent.args)(&spec.policy);
        let (conn, mut raw, init) = self.handshake(&bin, &args, &spec.cwd, &env).await?;
        let params = session_params(&spec.cwd, &spec.policy, &init);

        let mut early = Vec::new();
        let (session_id, session) = match &spec.resume {
            Some(id) => {
                let can_load = init
                    .pointer("/agentCapabilities/loadSession")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if !can_load {
                    return Err(Failure::new(
                        FailureClass::ResumeLost,
                        format!("{} cannot load sessions", self.agent.id),
                    ));
                }
                let mut p = params.clone();
                p["sessionId"] = json!(id);
                let res =
                    match tokio::time::timeout(SESSION_TIMEOUT, conn.request("session/load", p))
                        .await
                    {
                        Ok(Ok(v)) => v,
                        Ok(Err(Ok(e))) => return Err(mapper::load_failure(&e)),
                        Ok(Err(Err(f))) => return Err(f),
                        Err(_) => {
                            return Err(Failure::new(
                                FailureClass::Timeout,
                                "the agent did not answer session/load in time",
                            ));
                        }
                    };
                // The replay arrived before the answer; auriga's log already has it.
                while let Ok(m) = raw.try_recv() {
                    early.push(m);
                }
                let (_, convo) = mapper::count_replay(&early);
                if self.agent.empty_load_is_lost && convo == 0 {
                    return Err(Failure::new(
                        FailureClass::ResumeLost,
                        format!("{} loaded no history for session {id}", self.agent.id),
                    ));
                }
                early.retain(|m| m.get("method").and_then(Value::as_str) != Some("session/update"));
                (id.clone(), res)
            }
            None => {
                let mut res = call(&conn, "session/new", params.clone(), SESSION_TIMEOUT).await;
                if let (Err(f), Some(method)) = (&res, self.agent.auth_method)
                    && f.class == FailureClass::Auth
                {
                    call(
                        &conn,
                        "authenticate",
                        json!({ "methodId": method }),
                        SESSION_TIMEOUT,
                    )
                    .await?;
                    res = call(&conn, "session/new", params, SESSION_TIMEOUT).await;
                }
                let res = res?;
                let id = res
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        Failure::new(
                            FailureClass::ProviderError,
                            "session/new returned no sessionId",
                        )
                    })?
                    .to_owned();
                (id, res)
            }
        };

        let mut notices = Vec::new();
        let mut model = session
            .pointer("/models/currentModelId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let options = config_options(&session);
        let offered: Vec<String> = model_ids(&session)
            .into_iter()
            .chain(
                options
                    .iter()
                    .filter(|(id, cat, _)| id == "model" || cat == "model")
                    .flat_map(|(_, _, v)| v.clone()),
            )
            .collect();
        // A loaded session keeps its model; an agent that lists none cannot switch it.
        let switch = spec
            .model
            .as_ref()
            .filter(|m| model.as_ref() != Some(*m))
            .filter(|_| !(spec.resume.is_some() && offered.is_empty()));
        if let Some(m) = switch {
            let models = model_ids(&session);
            if models.iter().any(|x| x == m) {
                call(
                    &conn,
                    "session/set_model",
                    json!({ "sessionId": session_id, "modelId": m }),
                    SESSION_TIMEOUT,
                )
                .await?;
            } else if let Some((id, _, _)) = options
                .iter()
                .find(|(id, cat, v)| (id == "model" || cat == "model") && v.contains(m))
            {
                call(
                    &conn,
                    "session/set_config_option",
                    json!({ "sessionId": session_id, "configId": id, "value": m }),
                    SESSION_TIMEOUT,
                )
                .await?;
            } else {
                return Err(Failure::new(
                    FailureClass::ProviderError,
                    format!(
                        "{} does not offer model {m}; it offers: {}",
                        self.agent.id,
                        offered.join(", ")
                    ),
                ));
            }
            model = Some(m.clone());
        }
        if let Some(e) = &spec.effort {
            match options
                .iter()
                .find(|(_, cat, v)| cat == "thought_level" && v.contains(e))
            {
                Some((id, _, _)) => {
                    call(
                        &conn,
                        "session/set_config_option",
                        json!({ "sessionId": session_id, "configId": id, "value": e }),
                        SESSION_TIMEOUT,
                    )
                    .await?;
                }
                None => notices.push(format!(
                    "{} does not offer effort {e}; using its default.",
                    self.agent.id
                )),
            }
        }
        if let Some(modes) = session
            .pointer("/modes/availableModes")
            .and_then(Value::as_array)
        {
            let available: Vec<&str> = modes
                .iter()
                .filter_map(|m| m.get("id").and_then(Value::as_str))
                .collect();
            let current = session
                .pointer("/modes/currentModeId")
                .and_then(Value::as_str);
            let want = (self.agent.mode_ids)(spec.policy.mode)
                .iter()
                .find(|m| available.contains(m));
            if let Some(w) = want
                && Some(*w) != current
            {
                call(
                    &conn,
                    "session/set_mode",
                    json!({ "sessionId": session_id, "modeId": w }),
                    SESSION_TIMEOUT,
                )
                .await?;
            }
        }

        let nonce = auriga_core::clock::new_id("acp");
        let mapper = Arc::new(Mutex::new(Mapper::new(self.agent.clone(), nonce.clone())));
        let pending: Arc<Mutex<HashMap<String, Pending>>> = Arc::default();
        let (tx, rx) = mpsc::unbounded_channel();
        let _ = tx.send(DriverEvent::Native {
            native_id: session_id.clone(),
            model,
        });
        for message in notices {
            let _ = tx.send(DriverEvent::Notice {
                level: NoticeLevel::Warning,
                code: "effort_unsupported".into(),
                message,
            });
        }
        let writer = conn.writer()?;
        let (m2, p2) = (mapper.clone(), pending.clone());
        let mut exited = conn.exit_watch();
        let stderr = conn.stderr_handle();
        tokio::spawn(async move {
            let handle = |m: Value| -> bool {
                let out = m2.lock().unwrap_or_else(|e| e.into_inner()).on_message(&m);
                if let Some((k, p)) = out.pending {
                    p2.lock().unwrap_or_else(|e| e.into_inner()).insert(k, p);
                }
                if let Some(u) = out.unhandled {
                    let _ = writer.respond_error(
                        &u.id,
                        -32601,
                        &format!("auriga does not serve {}", u.method),
                    );
                }
                out.events.into_iter().all(|e| tx.send(e).is_ok())
            };
            for m in early {
                if !handle(m) {
                    return;
                }
            }
            while let Some(m) = raw.recv().await {
                if !handle(m) {
                    return;
                }
            }
            let _ = tokio::time::timeout(Duration::from_secs(5), exited.wait_for(|e| e.is_some()))
                .await;
            let code = exited.borrow().flatten();
            let tail = stderr.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let _ = tx.send(DriverEvent::Exited {
                code,
                stderr_tail: tail,
            });
        });
        Ok(Opened {
            live: Box::new(AcpLive {
                conn,
                agent: self.agent.clone(),
                session_id,
                mapper,
                pending,
                nonce,
                prompts: 0,
            }),
            events: rx,
        })
    }
}

struct AcpLive {
    conn: rpc::Conn,
    agent: Agent,
    session_id: String,
    mapper: Arc<Mutex<Mapper>>,
    pending: Arc<Mutex<HashMap<String, Pending>>>,
    nonce: String,
    prompts: u64,
}

impl AcpLive {
    fn cancel(&self) -> Result<(), Failure> {
        let mut p = json!({ "sessionId": self.session_id });
        if let Some(meta) = self.agent.cancel_meta {
            p["_meta"] = meta();
        }
        self.conn.notify("session/cancel", p)
    }
}

/// The `session/prompt` params for a turn.
pub fn prompt_params(session_id: &str, text: &str, prompt_id: Option<&str>) -> Value {
    let mut p = json!({
        "sessionId": session_id,
        "prompt": [{ "type": "text", "text": text }],
    });
    if let Some(id) = prompt_id {
        p["_meta"] = json!({ "promptId": id, "requestId": id });
    }
    p
}

#[async_trait]
impl Live for AcpLive {
    async fn start(&mut self, input: &Input) -> Result<(), Failure> {
        self.prompts += 1;
        let prompt_id = self
            .agent
            .prompt_id_meta
            .then(|| format!("{}-{}", self.nonce, self.prompts));
        reject_images(input)?;
        let id = self.conn.next_id();
        self.mapper
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .prompt_sent(id, prompt_id.clone());
        self.conn.request_streamed(
            id,
            "session/prompt",
            prompt_params(&self.session_id, &input.text, prompt_id.as_deref()),
        )
    }

    async fn steer(&mut self, input: &Input) -> Result<(), Failure> {
        reject_images(input)?;
        match self.agent.steer {
            Steer::Unsupported => Err(Failure::new(
                FailureClass::ProviderError,
                format!(
                    "{} cannot take input into a running turn; send it as the next turn",
                    self.agent.id
                ),
            )),
            Steer::Request(method) => {
                let r = call(
                    &self.conn,
                    method,
                    json!({ "sessionId": self.session_id, "text": input.text }),
                    Duration::from_secs(30),
                )
                .await?;
                if r.get("status").and_then(Value::as_str) == Some("queued") {
                    Ok(())
                } else {
                    Err(Failure::new(
                        FailureClass::ProviderError,
                        format!("{} did not queue the input: {r}", self.agent.id),
                    ))
                }
            }
        }
    }

    async fn interrupt(&mut self) -> Result<(), Failure> {
        self.cancel()
    }

    async fn respond(&mut self, key: &str, decision: &Decision) -> Result<(), Failure> {
        let pending = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key)
            .ok_or_else(|| {
                Failure::new(
                    FailureClass::ProviderError,
                    format!("no pending request {key}"),
                )
            })?;
        let result = mapper::response(&pending, decision, self.agent.session_allow_ids);
        self.conn.writer()?.respond(pending.id(), result)?;
        if matches!(decision, Decision::DenyAndStop { .. }) {
            self.cancel()?;
        }
        Ok(())
    }

    async fn close(mut self: Box<Self>) -> Result<(), Failure> {
        self.conn.shutdown().await;
        Ok(())
    }
}

/// ACP prompts carry text only here; an image fails loudly instead of being dropped.
fn reject_images(input: &Input) -> Result<(), Failure> {
    if input.images.is_empty() {
        Ok(())
    } else {
        Err(Failure::new(
            FailureClass::ProviderError,
            "unsupported: the ACP driver does not send image input",
        ))
    }
}
