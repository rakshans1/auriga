//! One claude process speaking newline-delimited JSON on stdin/stdout, with the SDK control
//! protocol multiplexed in: our `control_request`s are answered by `control_response`s that
//! echo the `request_id`; everything else is forwarded raw, in order, also a response that no
//! `control` call waits for.

use auriga_protocol::{Failure, FailureClass};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot, watch};

type ControlReply = oneshot::Sender<Result<Value, String>>;
type Pending = Arc<Mutex<Option<HashMap<String, ControlReply>>>>;

const STDERR_TAIL: usize = 4096;

/// A shorter value is no key, and would be found in any text.
const SECRET_LEN: usize = 8;

pub(crate) struct Proc {
    stdin: Option<mpsc::UnboundedSender<String>>,
    pending: Pending,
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
    from_shell: &[String],
) -> Result<(Proc, mpsc::UnboundedReceiver<Value>), Failure> {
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
        // Dropping stdin closes it: claude exits after the current turn.
    });

    // What claude prints there becomes the text of a failure, which is stored and sent.
    let mut secrets: Vec<(String, String)> = from_shell
        .iter()
        .filter_map(|name| Some((env.get(name)?.clone(), format!("${name}"))))
        .filter(|(value, _)| value.len() >= SECRET_LEN)
        .collect();
    // One value can hold another.
    secrets.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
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
            // The whole text, since a value can arrive in two parts.
            for (value, name) in &secrets {
                if t.contains(value) {
                    *t = t.replace(value, name);
                }
            }
            if t.len() > STDERR_TAIL * 2 {
                let mut cut = t.len() - STDERR_TAIL;
                while !t.is_char_boundary(cut) {
                    cut += 1;
                }
                t.drain(..cut);
            }
        }
    });

    let pending: Pending = Arc::new(Mutex::new(Some(HashMap::new())));
    let (raw_tx, raw_rx) = mpsc::unbounded_channel::<Value>();
    let pend = pending.clone();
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
            if v.get("type").and_then(Value::as_str) == Some("control_response") {
                let r = v.get("response").cloned().unwrap_or(Value::Null);
                let id = r
                    .get("request_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let waiter = pend
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_mut()
                    .and_then(|pending| pending.remove(&id));
                if let Some(w) = waiter {
                    let res = if r.get("subtype").and_then(Value::as_str) == Some("success") {
                        Ok(r.get("response").cloned().unwrap_or(json!({})))
                    } else {
                        Err(r
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("control request failed")
                            .to_owned())
                    };
                    let _ = w.send(res);
                    continue;
                }
            }
            if raw_tx.send(v).is_err() {
                break;
            }
        }
        // EOF: cancel current requests and reject later registrations.
        *pend.lock().unwrap_or_else(|e| e.into_inner()) = None;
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
        Proc {
            stdin: Some(in_tx),
            pending,
            next: AtomicU64::new(1),
            kill: Some(kill_tx),
            exited: exit_rx,
            stderr,
        },
        raw_rx,
    ))
}

impl Proc {
    pub(crate) fn send(&self, v: &Value) -> Result<(), Failure> {
        let line = serde_json::to_string(v)
            .map_err(|e| Failure::new(FailureClass::Crashed, e.to_string()))?;
        self.stdin
            .as_ref()
            .ok_or_else(|| Failure::new(FailureClass::Crashed, "stdin is closed"))?
            .send(line)
            .map_err(|_| Failure::new(FailureClass::Crashed, "the claude process is gone"))
    }

    /// Send a control request and wait for its response.
    pub(crate) async fn control(&self, request: Value) -> Result<Value, Failure> {
        let id = format!("auriga_{}", self.next.fetch_add(1, Ordering::Relaxed));
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let pending = pending.as_mut().ok_or_else(|| self.control_closed())?;
            pending.insert(id.clone(), tx);
        }
        if let Err(failure) =
            self.send(&json!({ "type": "control_request", "request_id": id, "request": request }))
        {
            if let Some(pending) = self
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_mut()
            {
                pending.remove(&id);
            }
            return Err(failure);
        }
        match rx.await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Err(Failure::new(FailureClass::ProviderError, e)),
            Err(_) => Err(self.control_closed()),
        }
    }

    fn control_closed(&self) -> Failure {
        Failure::new(
            FailureClass::Crashed,
            format!(
                "claude exited before answering: {}",
                self.stderr_tail().trim()
            ),
        )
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

    /// Close stdin, give claude a moment to exit, then kill it. Returns whether it is gone.
    pub(crate) async fn shutdown(&mut self) -> bool {
        self.stdin = None;
        let mut exited = self.exited.clone();
        let graceful =
            tokio::time::timeout(Duration::from_secs(3), exited.wait_for(|e| e.is_some()))
                .await
                .is_ok();
        if graceful {
            return true;
        }
        self.kill();
        matches!(
            tokio::time::timeout(Duration::from_secs(2), exited.wait_for(|e| e.is_some())).await,
            Ok(Ok(_))
        )
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        self.kill();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use std::task::Poll;

    #[tokio::test]
    async fn control_after_stdout_eof_fails_without_waiting() {
        let (proc, mut stdout) = spawn(
            Path::new("/bin/sh"),
            &["-c".into(), "exit 0".into()],
            &std::env::temp_dir(),
            &BTreeMap::new(),
            &[],
        )
        .unwrap();
        assert!(stdout.recv().await.is_none());
        let request = proc.control(json!({ "subtype": "initialize" }));
        tokio::pin!(request);
        let result = poll_fn(|cx| {
            let Poll::Ready(result) = request.as_mut().poll(cx) else {
                panic!("a closed stdout cannot answer new control requests");
            };
            Poll::Ready(result)
        })
        .await;
        assert_eq!(result.unwrap_err().class, FailureClass::Crashed);
    }

    #[tokio::test]
    async fn a_failure_names_the_shells_variables_without_their_values() {
        let env = BTreeMap::from([
            ("SEEDS_KEY".to_owned(), "seeds-secret".to_owned()),
            (
                "SEEDS_URL".to_owned(),
                "https://u:seeds-secret@example.com".to_owned(),
            ),
            ("SHORT".to_owned(), "1".to_owned()),
            ("OWN".to_owned(), "not-from-the-shell".to_owned()),
        ]);
        let (proc, mut stdout) = spawn(
            Path::new("/bin/sh"),
            &[
                "-c".into(),
                "printf '1 %s %s seeds-' $SEEDS_URL $OWN >&2; sleep 0.2; printf 'secret end' >&2"
                    .into(),
            ],
            &std::env::temp_dir(),
            &env,
            &["SEEDS_KEY".into(), "SEEDS_URL".into(), "SHORT".into()],
        )
        .unwrap();
        assert!(stdout.recv().await.is_none());
        tokio::time::timeout(Duration::from_secs(5), async {
            while !proc.stderr_tail().ends_with("end") {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            proc.stderr_tail(),
            "1 $SEEDS_URL not-from-the-shell $SEEDS_KEY end"
        );
    }
}
