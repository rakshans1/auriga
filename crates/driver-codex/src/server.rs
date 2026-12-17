//! One `codex app-server` process speaking JSON-RPC 2.0 (newline-delimited, no `jsonrpc`
//! field required) on stdin/stdout, shared by every session of one account. Responses resolve
//! our requests; notifications and server requests are routed to the session that owns their
//! `threadId`; account-wide rate-limit updates go to every session.

use auriga_protocol::{Failure, FailureClass};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot, watch};

const STDERR_TAIL: usize = 4096;
const INIT_TIMEOUT: Duration = Duration::from_secs(30);
/// Messages kept per thread that has no session yet (`thread/started` races the response).
const ORPHANS: usize = 256;

/// Notifications auriga never uses; codex skips sending them.
const OPT_OUT: &[&str] = &[
    "hook/started",
    "hook/completed",
    "turn/moderationMetadata",
    "mcpServer/startupStatus/updated",
    "thread/readState/changed",
    "rawResponseItem/completed",
    "rawResponse/completed",
];

/// Something for one session.
#[derive(Debug)]
pub(crate) enum Incoming {
    Notification(String, Value),
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    RateLimits(Value),
    Exited {
        code: Option<i32>,
        stderr_tail: String,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct RpcError {
    pub message: String,
}

type Waiters = Mutex<HashMap<u64, oneshot::Sender<Result<Value, RpcError>>>>;

#[derive(Default)]
struct Routes {
    live: HashMap<String, mpsc::UnboundedSender<Incoming>>,
    orphans: HashMap<String, Vec<Incoming>>,
    dead: Option<(Option<i32>, String)>,
}

pub(crate) struct Server {
    stdin: mpsc::UnboundedSender<String>,
    waiters: Arc<Waiters>,
    next: AtomicU64,
    routes: Arc<Mutex<Routes>>,
    kill: Mutex<Option<oneshot::Sender<()>>>,
    exited: watch::Receiver<Option<Option<i32>>>,
    stderr: Arc<Mutex<String>>,
    /// codex's version, from the `initialize` user agent.
    pub version: Option<String>,
    /// Effective account home from the server handshake, verified before strict opens.
    pub codex_home: Option<String>,
    pub pid: Option<u32>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Server {
    /// Spawn `bin app-server` and complete the `initialize` handshake.
    pub(crate) async fn spawn(
        bin: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<Arc<Self>, Failure> {
        let mut child = Command::new(bin)
            .arg("app-server")
            .current_dir(std::env::temp_dir())
            .env_clear()
            .envs(env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                let class = if e.kind() == std::io::ErrorKind::NotFound {
                    FailureClass::NotInstalled
                } else {
                    FailureClass::Crashed
                };
                Failure::new(class, format!("could not start {}: {e}", bin.display()))
            })?;
        let pid = child.id();
        let mut stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut stderr_pipe = child.stderr.take().expect("piped stderr");

        let (in_tx, mut in_rx) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            while let Some(line) = in_rx.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err()
                    || stdin.write_all(b"\n").await.is_err()
                    || stdin.flush().await.is_err()
                {
                    break;
                }
            }
        });

        let stderr = Arc::new(Mutex::new(String::new()));
        let tail = stderr.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            while let Ok(n) = stderr_pipe.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                let mut t = lock(&tail);
                t.push_str(&String::from_utf8_lossy(&buf[..n]));
                if t.len() > STDERR_TAIL * 2 {
                    let mut cut = t.len() - STDERR_TAIL;
                    while !t.is_char_boundary(cut) {
                        cut += 1;
                    }
                    t.drain(..cut);
                }
            }
        });

        let (kill_tx, kill_rx) = oneshot::channel::<()>();
        let (exit_tx, exit_rx) = watch::channel(None);
        tokio::spawn(async move {
            let status = tokio::select! {
                s = child.wait() => s,
                _ = kill_rx => {
                    let _ = child.start_kill();
                    child.wait().await
                }
            };
            // Only a successful wait confirms process termination. A wait error
            // closes the channel and must not acknowledge a strict detach.
            if let Ok(status) = status {
                let _ = exit_tx.send(Some(status.code()));
            }
        });

        let waiters: Arc<Waiters> = Arc::default();
        let routes: Arc<Mutex<Routes>> = Arc::default();
        let (w, r, st, ex) = (
            waiters.clone(),
            routes.clone(),
            stderr.clone(),
            exit_rx.clone(),
        );
        let replies = in_tx.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                let Ok(v) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                dispatch(v, &w, &r, &replies);
            }
            // EOF: nobody will answer; tell every session.
            lock(&w).clear();
            let mut ex = ex;
            let _ =
                tokio::time::timeout(Duration::from_secs(5), ex.wait_for(|e| e.is_some())).await;
            let code = ex.borrow().flatten();
            let tail = lock(&st).clone();
            let mut routes = lock(&r);
            routes.dead = Some((code, tail.clone()));
            for (_, tx) in routes.live.drain() {
                let _ = tx.send(Incoming::Exited {
                    code,
                    stderr_tail: tail.clone(),
                });
            }
            routes.orphans.clear();
        });

        let mut server = Self {
            stdin: in_tx,
            waiters,
            next: AtomicU64::new(1),
            routes,
            kill: Mutex::new(Some(kill_tx)),
            exited: exit_rx,
            stderr,
            version: None,
            codex_home: None,
            pid,
        };
        let init = server.call(
            "initialize",
            json!({
                "clientInfo": { "name": "auriga", "title": "auriga", "version": env!("CARGO_PKG_VERSION") },
                "capabilities": {
                    "experimentalApi": true,
                    "requestAttestation": false,
                    "optOutNotificationMethods": OPT_OUT,
                },
            }),
        );
        let resp = match tokio::time::timeout(INIT_TIMEOUT, init).await {
            Ok(Ok(v)) => v,
            Ok(Err(f)) => {
                let tail = server.stderr_tail();
                let mut f = f;
                if !tail.trim().is_empty() {
                    f.message = format!("{}: {}", f.message, tail.trim());
                }
                return Err(f);
            }
            Err(_) => {
                return Err(Failure::new(
                    FailureClass::Timeout,
                    "codex app-server did not answer initialize in time",
                ));
            }
        };
        server.codex_home = resp
            .get("codexHome")
            .and_then(Value::as_str)
            .map(str::to_owned);
        server.version = resp
            .get("userAgent")
            .and_then(Value::as_str)
            .and_then(version_from_user_agent);
        server.notify("initialized", None)?;
        Ok(Arc::new(server))
    }

    fn send(&self, v: &Value) -> Result<(), Failure> {
        let line = serde_json::to_string(v)
            .map_err(|e| Failure::new(FailureClass::Crashed, e.to_string()))?;
        self.stdin
            .send(line)
            .map_err(|_| Failure::new(FailureClass::Crashed, "the codex app-server is gone"))
    }

    pub(crate) fn notify(&self, method: &str, params: Option<Value>) -> Result<(), Failure> {
        let mut m = json!({ "jsonrpc": "2.0", "method": method });
        if let Some(p) = params {
            m["params"] = p;
        }
        self.send(&m)
    }

    /// A request whose JSON-RPC error is returned as data, not a failure.
    pub(crate) async fn request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Result<Value, RpcError>, Failure> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        lock(&self.waiters).insert(id, tx);
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))?;
        rx.await.map_err(|_| {
            Failure::new(
                FailureClass::Crashed,
                format!(
                    "codex app-server exited before answering {method}: {}",
                    self.stderr_tail().trim()
                ),
            )
        })
    }

    /// A request whose JSON-RPC error becomes a classified failure.
    pub(crate) async fn call(&self, method: &str, params: Value) -> Result<Value, Failure> {
        self.request(method, params).await?.map_err(|e| {
            crate::mapper::classify_error(&format!("{method}: {}", e.message), None, None)
        })
    }

    /// Answer a server request.
    pub(crate) fn reply(&self, id: &Value, result: Value) -> Result<(), Failure> {
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "result": result }))
    }

    pub(crate) fn reply_error(&self, id: &Value, message: &str) -> Result<(), Failure> {
        self.send(
            &json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32601, "message": message } }),
        )
    }

    /// Route this thread's messages to `tx`, replaying what arrived before.
    pub(crate) fn register(
        &self,
        thread: &str,
        tx: mpsc::UnboundedSender<Incoming>,
    ) -> Result<(), Failure> {
        let mut r = lock(&self.routes);
        if let Some((code, tail)) = &r.dead {
            let _ = tx.send(Incoming::Exited {
                code: *code,
                stderr_tail: tail.clone(),
            });
            return Err(Failure::new(
                FailureClass::Crashed,
                "the codex app-server is gone",
            ));
        }
        for m in r.orphans.remove(thread).unwrap_or_default() {
            let _ = tx.send(m);
        }
        r.live.insert(thread.to_owned(), tx);
        Ok(())
    }

    pub(crate) fn unregister(&self, thread: &str) {
        let mut r = lock(&self.routes);
        r.live.remove(thread);
        r.orphans.remove(thread);
    }

    pub(crate) fn is_alive(&self) -> bool {
        self.exited.borrow().is_none() && lock(&self.routes).dead.is_none()
    }

    pub(crate) fn stderr_tail(&self) -> String {
        lock(&self.stderr).clone()
    }

    /// A strict session owns its server. Wait for the process before releasing its writer.
    pub(crate) async fn stop_exclusive(&self) -> Result<(), Failure> {
        self.kill();
        let mut exited = self.exited.clone();
        match tokio::time::timeout(crate::CLOSE_TIMEOUT, exited.wait_for(Option::is_some)).await {
            Ok(Ok(_)) => Ok(()),
            _ => Err(Failure::new(
                FailureClass::Timeout,
                "could not confirm Codex server exit",
            )),
        }
    }

    pub(crate) fn kill(&self) {
        if let Some(k) = lock(&self.kill).take() {
            let _ = k.send(());
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

/// `auriga/0.167.0 (Mac OS …) …` → `0.167.0`: codex reports its own version after the client name.
pub(crate) fn version_from_user_agent(ua: &str) -> Option<String> {
    ua.split_whitespace()
        .next()
        .and_then(|first| first.split_once('/'))
        .map(|(_, v)| v.to_owned())
        .filter(|v| !v.is_empty())
}

fn dispatch(
    v: Value,
    waiters: &Waiters,
    routes: &Mutex<Routes>,
    replies: &mpsc::UnboundedSender<String>,
) {
    let method = v.get("method").and_then(Value::as_str).map(str::to_owned);
    let id = v.get("id").cloned().filter(|i| !i.is_null());
    match (method, id) {
        (None, Some(id)) => {
            let Some(n) = id.as_u64() else { return };
            let Some(w) = lock(waiters).remove(&n) else {
                return;
            };
            let res = match v.get("error").filter(|e| !e.is_null()) {
                Some(e) => Err(RpcError {
                    message: e
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("codex returned an error")
                        .to_owned(),
                }),
                None => Ok(v.get("result").cloned().unwrap_or(Value::Null)),
            };
            let _ = w.send(res);
        }
        (Some(method), Some(id)) => {
            let params = v.get("params").cloned().unwrap_or(Value::Null);
            let thread = thread_of(&params);
            let r = lock(routes);
            match thread.as_deref().and_then(|t| r.live.get(t)) {
                Some(tx) => {
                    let _ = tx.send(Incoming::Request { id, method, params });
                }
                None => {
                    drop(r);
                    // Nobody can answer it (auth refresh, attestation, dynamic tools): say so.
                    let err = json!({ "jsonrpc": "2.0", "id": id, "error": {
                        "code": -32601, "message": format!("auriga does not handle {method}") } });
                    let _ = replies.send(err.to_string());
                }
            }
        }
        (Some(method), None) => {
            let params = v.get("params").cloned().unwrap_or(Value::Null);
            let mut r = lock(routes);
            if method == "account/rateLimits/updated" {
                if let Some(rl) = params.get("rateLimits") {
                    for tx in r.live.values() {
                        let _ = tx.send(Incoming::RateLimits(rl.clone()));
                    }
                }
                return;
            }
            let Some(thread) = thread_of(&params) else {
                return;
            };
            match r.live.get(&thread) {
                Some(tx) => {
                    let _ = tx.send(Incoming::Notification(method, params));
                }
                None => {
                    let q = r.orphans.entry(thread).or_default();
                    if q.len() < ORPHANS {
                        q.push(Incoming::Notification(method, params));
                    }
                }
            }
        }
        (None, None) => {}
    }
}

fn thread_of(params: &Value) -> Option<String> {
    params
        .get("threadId")
        .or_else(|| params.pointer("/thread/id"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// One app-server per account (and API-key opt-in), shared by its sessions. A server lives as
/// long as a session or probe holds it.
#[derive(Default)]
pub(crate) struct Pool {
    servers: tokio::sync::Mutex<HashMap<String, Weak<Server>>>,
}

impl Pool {
    pub(crate) async fn get(
        &self,
        key: &str,
        bin: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<Arc<Server>, Failure> {
        let mut servers = self.servers.lock().await;
        if let Some(s) = servers.get(key).and_then(Weak::upgrade)
            && s.is_alive()
        {
            return Ok(s);
        }
        let s = Server::spawn(bin, env).await?;
        servers.retain(|_, w| w.strong_count() > 0);
        servers.insert(key.to_owned(), Arc::downgrade(&s));
        Ok(s)
    }

    /// How many app-server processes are alive.
    pub(crate) async fn live(&self) -> usize {
        self.servers
            .lock()
            .await
            .values()
            .filter_map(Weak::upgrade)
            .filter(|s| s.is_alive())
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_comes_after_the_client_name() {
        assert_eq!(
            version_from_user_agent("auriga/0.167.0 (Mac OS 27.2.1; arm64) xterm (auriga; 0.1.0)")
                .as_deref(),
            Some("0.167.0")
        );
        assert_eq!(version_from_user_agent(""), None);
    }
}
