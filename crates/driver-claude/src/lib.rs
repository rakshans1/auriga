//! auriga's driver for the `claude` CLI.
//!
//! One process per session, started as
//! `claude -p --input-format stream-json --output-format stream-json --verbose
//! --include-partial-messages --permission-prompt-tool stdio …` with stdin kept open.
//! User turns are written as `{"type":"user",…}` lines; the SDK control protocol rides the
//! same pipes: `initialize`, `interrupt`, `set_model`, `apply_flag_settings` and `set_permission_mode` go out as `control_request`s,
//! and the CLI asks for tool permission with a `can_use_tool` `control_request` that auriga
//! answers with a `control_response`. Shapes verified against claude 2.1.322; recordings in
//! `fixtures/claude/<version>/`.

pub mod mapper;
mod process;

use async_trait::async_trait;
use auriga_core::env::which;
use auriga_core::{Driver, DriverEvent, Live, Opened, ProbeSpec, SessionSpec, Setting};
use auriga_protocol::rpc::{Probe, ProviderInfo};
use auriga_protocol::*;
use mapper::{Mapper, PendingPermission, classify_result, permission_response};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

pub const PROVIDER: &str = "claude";
/// What `--effort` and the `effortLevel` setting take.
const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];
const INIT_TIMEOUT: Duration = Duration::from_secs(45);

/// The claude driver. `bin` overrides the `claude` found on the login PATH.
#[derive(Debug, Clone, Default)]
pub struct ClaudeDriver {
    bin: Option<PathBuf>,
}

impl ClaudeDriver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_bin(bin: impl Into<PathBuf>) -> Self {
        Self {
            bin: Some(bin.into()),
        }
    }

    fn resolve(&self, path: &str) -> Result<PathBuf, Failure> {
        match &self.bin {
            Some(b) => Ok(b.clone()),
            None => which("claude", path).ok_or_else(|| {
                Failure::new(
                    FailureClass::NotInstalled,
                    "claude is not on the login shell's PATH",
                )
            }),
        }
    }
}

/// The base flags every claude process gets.
fn base_args() -> Vec<String> {
    [
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--permission-prompt-tool",
        "stdio",
    ]
    .map(String::from)
    .to_vec()
}

/// Claude permission mode for an auriga policy mode. `full` runs in acceptEdits and auriga's
/// policy allows the rest, so `always_ask` still holds.
pub fn permission_mode(mode: PolicyMode) -> &'static str {
    match mode {
        PolicyMode::Ask => "default",
        PolicyMode::AutoEdits | PolicyMode::Full => "acceptEdits",
        PolicyMode::Auto => "auto",
    }
}

/// The full argument list for a session.
pub fn session_args(spec: &SessionSpec) -> Vec<String> {
    let mut a = vec!["-p".to_string()];
    // Variadic flags first, each followed by another flag.
    if !spec.policy.allow_dirs.is_empty() {
        a.push("--add-dir".into());
        a.extend(spec.policy.allow_dirs.iter().cloned());
    }
    if !spec.policy.network {
        a.extend(["--disallowedTools", "WebFetch", "WebSearch"].map(String::from));
    }
    a.extend(base_args().into_iter().skip(1));
    a.extend([
        "--permission-mode".into(),
        spec.policy
            .claude_permission_mode
            .map_or(permission_mode(spec.policy.mode), |m| m.as_str())
            .into(),
    ]);
    // Only makes the mode available; the session runs in the one above.
    if spec.policy.claude_bypass_available
        && spec
            .policy
            .claude_permission_mode
            .is_some_and(|m| m != ClaudePermissionMode::BypassPermissions)
    {
        a.push("--allow-dangerously-skip-permissions".into());
    }
    if !spec.policy.always_ask.is_empty() {
        let ask: Vec<String> = spec
            .policy
            .always_ask
            .iter()
            .map(|p| format!("Bash({}:*)", p.trim()))
            .collect();
        a.extend([
            "--settings".into(),
            json!({ "permissions": { "ask": ask } }).to_string(),
        ]);
    }
    if let Some(m) = &spec.model {
        a.extend(["--model".into(), m.clone()]);
    }
    if let Some(e) = &spec.effort {
        a.extend(["--effort".into(), e.clone()]);
    }
    if let Some(r) = &spec.resume {
        a.extend(["--resume".into(), r.clone()]);
    }
    a
}

fn account_env(account: &rpc::Account, env: &mut std::collections::BTreeMap<String, String>) {
    if let Some(dir) = &account.dir {
        env.insert("CLAUDE_CONFIG_DIR".into(), dir.clone());
    }
}

/// Start a process and complete the `initialize` handshake. Returns the initialize response
/// and anything claude printed before it. A `result` error before the handshake (for
/// example "No conversation found") fails with its class.
async fn start(
    bin: &Path,
    args: &[String],
    cwd: &Path,
    env: &std::collections::BTreeMap<String, String>,
    from_shell: &[String],
) -> Result<
    (
        process::Proc,
        mpsc::UnboundedReceiver<Value>,
        Value,
        Vec<Value>,
    ),
    Failure,
> {
    let (proc, mut raw) = process::spawn(bin, args, cwd, env, from_shell)?;
    let init = proc.control(json!({ "subtype": "initialize", "hooks": null }));
    let (resp, buffered) = await_initialize(init, &mut raw, || proc.stderr_tail()).await?;
    Ok((proc, raw, resp, buffered))
}

async fn await_initialize(
    init: impl Future<Output = Result<Value, Failure>>,
    raw: &mut mpsc::UnboundedReceiver<Value>,
    stderr_tail: impl FnOnce() -> String,
) -> Result<(Value, Vec<Value>), Failure> {
    tokio::pin!(init);
    let deadline = tokio::time::Instant::now() + INIT_TIMEOUT;
    let timer = tokio::time::sleep_until(deadline);
    tokio::pin!(timer);
    let mut buffered = Vec::new();
    let failure = loop {
        tokio::select! {
            result = &mut init => match result {
                Ok(response) => return Ok((response, buffered)),
                Err(failure) => break failure,
            },
            Some(message) = raw.recv() => {
                if let Some(failure) = startup_result_failure(&message) {
                    return Err(failure);
                }
                buffered.push(message);
            },
            _ = &mut timer => {
                return Err(Failure::new(FailureClass::Timeout, "claude did not answer initialize in time"));
            }
        }
    };
    // Losing the control pipe can race the stdout reader. Drain stdout before
    // reporting a crash so an early result such as resume_lost is classified.
    if failure.class == FailureClass::Crashed {
        while let Ok(Some(message)) = tokio::time::timeout_at(deadline, raw.recv()).await {
            if let Some(failure) = startup_result_failure(&message) {
                return Err(failure);
            }
        }
    }
    let tail = stderr_tail();
    if tail.trim().is_empty() {
        return Err(failure);
    }
    let mut classified = mapper::classify_text(tail.trim(), None, None, None);
    if classified.class == FailureClass::ProviderError {
        classified.class = FailureClass::Crashed;
        classified.retryable = true;
    }
    Err(classified)
}

fn startup_result_failure(message: &Value) -> Option<Failure> {
    if message.get("type").and_then(Value::as_str) != Some("result")
        || message.get("is_error").and_then(Value::as_bool) != Some(true)
    {
        return None;
    }
    Some(
        classify_result(message, None)
            .1
            .unwrap_or_else(|| Failure::new(FailureClass::Crashed, "claude failed to start")),
    )
}

#[async_trait]
impl Driver for ClaudeDriver {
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
                    Ok(Ok(o)) if o.status.success() => String::from_utf8_lossy(&o.stdout)
                        .split_whitespace()
                        .next()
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
        let mut env = spec.env;
        account_env(&spec.account, &mut env);
        let bin = self.resolve(env.get("PATH").map(String::as_str).unwrap_or_default())?;
        let mut args = base_args();
        args.extend(["--permission-mode".into(), "default".into()]);
        let cwd = std::env::temp_dir();
        let (mut proc, _raw, resp, _) = start(&bin, &args, &cwd, &env, &[]).await?;
        proc.shutdown().await;
        Ok(probe_from_initialize(&resp, spec.account.id))
    }

    fn continues_sessions(&self) -> bool {
        true
    }

    fn check_setting(&self, setting: &Setting) -> Result<(), String> {
        match setting {
            // It becomes an argument of the next start.
            Setting::Model(m)
                if m.is_empty()
                    || m.starts_with('-')
                    || m.chars().any(|c| c.is_whitespace() || c.is_control()) =>
            {
                Err("invalid model".into())
            }
            Setting::Effort(e) if !EFFORTS.contains(&e.as_str()) => {
                Err(format!("effort is one of {}", EFFORTS.join(", ")))
            }
            _ => Ok(()),
        }
    }

    fn clears_sessions(&self) -> bool {
        true
    }

    async fn open(&self, spec: SessionSpec) -> Result<Opened, Failure> {
        let mut env = spec.env.clone();
        account_env(&spec.account, &mut env);
        let path = spec
            .cli_path
            .as_deref()
            .or(env.get("PATH").map(String::as_str));
        let bin = self.resolve(path.unwrap_or_default())?;
        let args = session_args(&spec);
        let (proc, mut raw, _resp, buffered) =
            start(&bin, &args, &spec.cwd, &env, &spec.from_shell).await?;

        let mapper = Arc::new(Mutex::new(Mapper::resuming(spec.resume.clone())));
        let perms: Arc<Mutex<HashMap<String, PendingPermission>>> = Arc::default();
        let asked: Arc<Mutex<HashMap<String, Setting>>> = Arc::default();
        let (tx, rx) = mpsc::unbounded_channel();
        let (m2, p2, a2) = (mapper.clone(), perms.clone(), asked.clone());
        let mut exited = proc.exit_watch();
        let stderr = proc.stderr_handle();
        tokio::spawn(async move {
            let handle = |m: Value| -> bool {
                if m.get("type").and_then(Value::as_str) == Some("control_response") {
                    let answer = configured(&m, &mut a2.lock().unwrap_or_else(|e| e.into_inner()));
                    return answer.is_none_or(|e| tx.send(e).is_ok());
                }
                let (events, perm) = m2.lock().unwrap_or_else(|e| e.into_inner()).on_message(&m);
                if let Some((k, p)) = perm {
                    p2.lock().unwrap_or_else(|e| e.into_inner()).insert(k, p);
                }
                events.into_iter().all(|e| tx.send(e).is_ok())
            };
            for m in buffered {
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
            live: Box::new(ClaudeLive {
                proc,
                mapper,
                perms,
                asked,
            }),
            events: rx,
        })
    }
}

/// A probe from the `initialize` response (no model call).
pub fn probe_from_initialize(resp: &Value, account: AccountId) -> Probe {
    let acc = resp.get("account").cloned().unwrap_or(Value::Null);
    let s = |k: &str| acc.get(k).and_then(Value::as_str).map(str::to_owned);
    let api_key_source = s("apiKeySource").unwrap_or_else(|| "none".into());
    let signed_in = s("email").is_some()
        || s("subscriptionType").is_some()
        || s("tokenSource").is_some()
        || api_key_source != "none";
    Probe {
        provider: PROVIDER.into(),
        account,
        signed_in,
        version: resp
            .get("claude_code_version")
            .and_then(Value::as_str)
            .map(str::to_owned),
        plan: s("subscriptionType"),
        email: s("email"),
        organization: s("organization"),
        api_key_source: Some(api_key_source),
        models: resp
            .get("models")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|m| m.get("value").and_then(Value::as_str).map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default(),
        limits: None,
        failure: (!signed_in).then(|| {
            Failure::new(
                FailureClass::Auth,
                "claude is not signed in; run `claude` and /login",
            )
        }),
    }
}

/// The user message line for a turn.
pub fn user_message(text: &str, uuid: &str) -> Value {
    user_message_with(text, &[], uuid)
}

/// A stream-json user message: one `image` block per attachment (base64), then the text.
pub fn user_message_with(text: &str, images: &[Value], uuid: &str) -> Value {
    let mut content: Vec<Value> = images.to_vec();
    content.push(json!({ "type": "text", "text": text }));
    json!({
        "type": "user",
        "session_id": "",
        "message": { "role": "user", "content": content },
        "parent_tool_use_id": null,
        "uuid": uuid,
    })
}

/// Only the session manager can resolve local paths.
pub fn image_block(image: &ImageInput) -> Result<Value, Failure> {
    auriga_core::images::validate_image(image)?;
    Ok(inline_block(image))
}

fn inline_block(image: &ImageInput) -> Value {
    json!({
        "type": "image",
        "source": { "type": "base64", "media_type": image.media_type, "data": image.data },
    })
}

/// The answer to a setting that was asked for. Claude names the permission mode that is in effect
/// now, which need not be the one asked for.
fn configured(m: &Value, asked: &mut HashMap<String, Setting>) -> Option<DriverEvent> {
    let r = m.get("response")?;
    let key = r.get("request_id").and_then(Value::as_str)?;
    let setting = asked.remove(key)?;
    let result = if r.get("subtype").and_then(Value::as_str) == Some("success") {
        let mode = r.pointer("/response/mode").cloned();
        Ok(match (setting, mode) {
            (Setting::PermissionMode(m), Some(now)) => {
                Setting::PermissionMode(serde_json::from_value(now).unwrap_or(m))
            }
            (setting, _) => setting,
        })
    } else {
        Err(Failure::new(
            FailureClass::ProviderError,
            r.get("error")
                .and_then(Value::as_str)
                .unwrap_or("claude refused the change"),
        ))
    };
    Some(DriverEvent::Configured {
        key: key.to_owned(),
        result,
    })
}

struct ClaudeLive {
    proc: process::Proc,
    mapper: Arc<Mutex<Mapper>>,
    perms: Arc<Mutex<HashMap<String, PendingPermission>>>,
    /// Settings that claude was asked for and has not answered, by request id.
    asked: Arc<Mutex<HashMap<String, Setting>>>,
}

impl ClaudeLive {
    async fn send_user(&mut self, input: &Input, steer: bool) -> Result<(), Failure> {
        let images = if input.images.is_empty() {
            Vec::new()
        } else {
            let input = input.clone();
            tokio::task::spawn_blocking(move || {
                auriga_core::images::validate_inline(&input)?;
                Ok::<_, Failure>(input.images.iter().map(inline_block).collect())
            })
            .await
            .map_err(|_| Failure::new(FailureClass::ProviderError, "image validation failed"))??
        };
        let uuid = uuid::Uuid::new_v4().to_string();
        self.mapper
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sent_user(uuid.clone(), steer);
        self.proc
            .send(&user_message_with(&input.text, &images, &uuid))
    }
}

#[async_trait]
impl Live for ClaudeLive {
    async fn start(&mut self, input: &Input) -> Result<(), Failure> {
        self.send_user(input, false).await
    }

    async fn steer(&mut self, input: &Input) -> Result<(), Failure> {
        self.send_user(input, true).await
    }

    async fn interrupt(&mut self) -> Result<(), Failure> {
        self.proc
            .control(json!({ "subtype": "interrupt" }))
            .await
            .map(|_| ())
    }

    async fn respond(&mut self, key: &str, decision: &Decision) -> Result<(), Failure> {
        let pending = self
            .perms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key)
            .ok_or_else(|| {
                Failure::new(
                    FailureClass::ProviderError,
                    format!("no pending permission {key}"),
                )
            })?;
        let response = permission_response(&pending, decision);
        self.proc.send(&json!({
            "type": "control_response",
            "response": { "subtype": "success", "request_id": key, "response": response },
        }))
    }

    async fn configure(&mut self, key: &str, setting: &Setting) -> Result<(), Failure> {
        let request = match setting {
            Setting::Model(m) => json!({ "subtype": "set_model", "model": m }),
            Setting::Effort(e) => {
                json!({ "subtype": "apply_flag_settings", "settings": { "effortLevel": e } })
            }
            Setting::PermissionMode(m) => {
                json!({ "subtype": "set_permission_mode", "mode": m.as_str() })
            }
        };
        let asked = || self.asked.lock().unwrap_or_else(|e| e.into_inner());
        asked().insert(key.to_owned(), setting.clone());
        let sent = self
            .proc
            .send(&json!({ "type": "control_request", "request_id": key, "request": request }));
        if sent.is_err() {
            asked().remove(key);
        }
        sent
    }

    async fn clear(&mut self) -> Result<(), Failure> {
        let uuid = uuid::Uuid::new_v4().to_string();
        self.mapper
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sent_clear(uuid.clone());
        self.proc.send(&user_message("/clear", &uuid))
    }

    async fn close(mut self: Box<Self>) -> Result<(), Failure> {
        if self.proc.shutdown().await {
            return Ok(());
        }
        Err(Failure::new(
            FailureClass::Crashed,
            "claude did not exit after it was killed",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{poll_fn, ready};
    use std::task::Poll;

    #[tokio::test]
    async fn lost_resume_result_outlives_the_control_pipe() {
        let (stdout, mut raw) = mpsc::unbounded_channel();
        let control = ready(Err(Failure::new(FailureClass::Crashed, "broken pipe")));
        let handshake = await_initialize(control, &mut raw, String::new);
        tokio::pin!(handshake);
        poll_fn(|cx| {
            assert!(handshake.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        stdout
            .send(json!({
                "type": "result",
                "subtype": "error_during_execution",
                "is_error": true,
                "errors": ["No conversation found with session ID: example"]
            }))
            .unwrap();
        assert_eq!(handshake.await.unwrap_err().class, FailureClass::ResumeLost);
    }
}
