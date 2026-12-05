//! One ACP agent process speaking JSON-RPC 2.0 as newline-delimited JSON on stdin/stdout.
//!
//! Our requests are answered by responses that echo the id. Most are awaited directly
//! ([`Conn::request`]); `session/prompt` is *streamed* ([`Conn::request_streamed`]): its
//! response is forwarded in order with the notifications, because it marks the turn's end and
//! must not overtake the `session/update`s before it. The agent's own requests
//! (`session/request_permission`, `fs/*`, …) and notifications are forwarded raw.

use auriga_protocol::{Failure, FailureClass};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot, watch};

/// A JSON-RPC error object from the agent.
#[derive(Debug, Clone, PartialEq)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

impl RpcError {
    pub fn from_value(v: &Value) -> Self {
        Self {
            code: v.get("code").and_then(Value::as_i64).unwrap_or(0),
            message: v
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("error")
                .to_owned(),
            data: v.get("data").cloned().filter(|d| !d.is_null()),
        }
    }

    /// The message with `data` appended when it carries detail.
    pub fn text(&self) -> String {
        match &self.data {
            Some(Value::String(s)) => format!("{}: {s}", self.message),
            Some(d) => format!("{}: {d}", self.message),
            None => self.message.clone(),
        }
    }
}

type Waiters = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, RpcError>>>>>;

/// `AURIGA_ACP_TRACE=<file>` (in auriga's own environment) appends every line sent (`>`)
/// and received (`<`) to the file: how the fixtures under fixtures/acp/ are checked.
type Trace = Option<Arc<Mutex<std::fs::File>>>;

fn open_trace() -> Trace {
    let path = std::env::var_os("AURIGA_ACP_TRACE")?;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .ok()
        .map(|f| Arc::new(Mutex::new(f)))
}

fn trace(t: &Trace, dir: &str, line: &str) {
    if let Some(f) = t {
        use std::io::Write;
        let mut f = f.lock().unwrap_or_else(|e| e.into_inner());
        let _ = writeln!(f, "{dir} {line}");
    }
}

/// A cloneable handle that writes lines to the agent's stdin.
#[derive(Clone)]
pub(crate) struct Writer {
    tx: mpsc::UnboundedSender<String>,
    trace: Trace,
}

impl Writer {
    pub(crate) fn send(&self, v: &Value) -> Result<(), Failure> {
        let line = serde_json::to_string(v)
            .map_err(|e| Failure::new(FailureClass::Crashed, e.to_string()))?;
        trace(&self.trace, ">", &line);
        self.tx
            .send(line)
            .map_err(|_| Failure::new(FailureClass::Crashed, "the agent process is gone"))
    }

    /// Answer a request the agent sent.
    pub(crate) fn respond(&self, id: &Value, result: Value) -> Result<(), Failure> {
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "result": result }))
    }

    pub(crate) fn respond_error(
        &self,
        id: &Value,
        code: i64,
        message: &str,
    ) -> Result<(), Failure> {
        self.send(&json!({
            "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message },
        }))
    }
}

const STDERR_TAIL: usize = 4096;

pub(crate) struct Conn {
    stdin: Option<Writer>,
    waiters: Waiters,
    streamed: Arc<Mutex<HashSet<u64>>>,
    next: AtomicU64,
    kill: Option<oneshot::Sender<()>>,
    exited: watch::Receiver<Option<Option<i32>>>,
    stderr: Arc<Mutex<String>>,
}

pub(crate) fn spawn(
    bin: &Path,
    args: &[String],
    cwd: &Path,
    env: &BTreeMap<String, String>,
) -> Result<(Conn, mpsc::UnboundedReceiver<Value>), Failure> {
    let mut child = Command::new(bin)
        .args(args)
        .current_dir(cwd)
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
    let mut stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let mut stderr_pipe = child.stderr.take().expect("piped stderr");

    let tr = open_trace();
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
            let mut t = tail.lock().unwrap_or_else(|e| e.into_inner());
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

    let waiters: Waiters = Arc::default();
    let streamed: Arc<Mutex<HashSet<u64>>> = Arc::default();
    let (raw_tx, raw_rx) = mpsc::unbounded_channel::<Value>();
    let (w2, s2, tr2) = (waiters.clone(), streamed.clone(), tr.clone());
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            trace(&tr2, "<", line);
            let Ok(v) = serde_json::from_str::<Value>(line) else {
                continue; // agents sometimes log to stdout; JSON-RPC lines are objects
            };
            let is_response = v.get("method").is_none()
                && (v.get("result").is_some() || v.get("error").is_some());
            if is_response && let Some(id) = v.get("id").and_then(Value::as_u64) {
                if s2.lock().unwrap_or_else(|e| e.into_inner()).remove(&id) {
                    if raw_tx.send(v).is_err() {
                        break;
                    }
                    continue;
                }
                let waiter = w2.lock().unwrap_or_else(|e| e.into_inner()).remove(&id);
                if let Some(w) = waiter {
                    let res = match v.get("error") {
                        Some(e) => Err(RpcError::from_value(e)),
                        None => Ok(v.get("result").cloned().unwrap_or(Value::Null)),
                    };
                    let _ = w.send(res);
                }
                continue;
            }
            if raw_tx.send(v).is_err() {
                break;
            }
        }
        // EOF: nobody will answer the outstanding requests.
        w2.lock().unwrap_or_else(|e| e.into_inner()).clear();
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
        let _ = exit_tx.send(Some(status.ok().and_then(|s| s.code())));
    });

    Ok((
        Conn {
            stdin: Some(Writer {
                tx: in_tx,
                trace: tr,
            }),
            waiters,
            streamed,
            next: AtomicU64::new(1),
            kill: Some(kill_tx),
            exited: exit_rx,
            stderr,
        },
        raw_rx,
    ))
}

impl Conn {
    pub(crate) fn writer(&self) -> Result<Writer, Failure> {
        self.stdin
            .clone()
            .ok_or_else(|| Failure::new(FailureClass::Crashed, "stdin is closed"))
    }

    fn send(&self, v: &Value) -> Result<(), Failure> {
        self.writer()?.send(v)
    }

    /// Send a request and wait for its response. `Err(Ok(e))` is the agent's error;
    /// `Err(Err(f))` is a transport failure (the process is gone).
    pub(crate) async fn request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, Result<RpcError, Failure>> {
        let id = self.next_id();
        let (tx, rx) = oneshot::channel();
        self.waiters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, tx);
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
            .map_err(Err)?;
        match rx.await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Err(Ok(e)),
            Err(_) => Err(Err(Failure::new(
                FailureClass::Crashed,
                format!(
                    "the agent exited before answering {method}: {}",
                    self.stderr_tail().trim()
                ),
            ))),
        }
    }

    pub(crate) fn next_id(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    /// Send request `id` (from [`Self::next_id`]); its response arrives on the raw channel,
    /// in order with the notifications.
    pub(crate) fn request_streamed(
        &self,
        id: u64,
        method: &str,
        params: Value,
    ) -> Result<(), Failure> {
        self.streamed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id);
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
    }

    pub(crate) fn notify(&self, method: &str, params: Value) -> Result<(), Failure> {
        self.send(&json!({ "jsonrpc": "2.0", "method": method, "params": params }))
    }

    pub(crate) fn stderr_tail(&self) -> String {
        let t = self.stderr.lock().unwrap_or_else(|e| e.into_inner());
        let start = t.len().saturating_sub(STDERR_TAIL);
        let mut s = start;
        while !t.is_char_boundary(s) {
            s += 1;
        }
        t[s..].to_owned()
    }

    pub(crate) fn exit_watch(&self) -> watch::Receiver<Option<Option<i32>>> {
        self.exited.clone()
    }

    pub(crate) fn stderr_handle(&self) -> Arc<Mutex<String>> {
        self.stderr.clone()
    }

    pub(crate) fn kill(&mut self) {
        if let Some(k) = self.kill.take() {
            let _ = k.send(());
        }
    }

    /// Close stdin, give the agent a moment to exit, then kill it.
    pub(crate) async fn shutdown(&mut self) {
        self.stdin = None;
        let mut exited = self.exited.clone();
        let graceful =
            tokio::time::timeout(Duration::from_secs(2), exited.wait_for(|e| e.is_some()))
                .await
                .is_ok();
        if !graceful {
            self.kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), exited.wait_for(|e| e.is_some()))
                .await;
        }
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.kill();
    }
}
