//! JSON-RPC dispatch and the socket / stdio listeners.

use crate::ServeOptions;
use auriga_core::SessionManager;
use auriga_core::clock;
use auriga_protocol::rpc::*;
use auriga_protocol::{PROTOCOL_VERSION, SubscriptionId};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

pub struct Server {
    mgr: SessionManager,
    started_at: String,
    socket: Option<PathBuf>,
    data_dir: PathBuf,
    clients: AtomicU32,
    next_sub: AtomicU64,
}

impl Server {
    pub fn new(mgr: SessionManager, socket: Option<PathBuf>, data_dir: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            mgr,
            started_at: clock::now(),
            socket,
            data_dir,
            clients: AtomicU32::new(0),
            next_sub: AtomicU64::new(1),
        })
    }

    pub fn manager(&self) -> &SessionManager {
        &self.mgr
    }

    /// Serve one connection until it closes.
    pub async fn connection<R, W>(self: Arc<Self>, reader: R, mut writer: W)
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        self.clients.fetch_add(1, Ordering::Relaxed);
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
        let writer_task = tokio::spawn(async move {
            while let Some(line) = out_rx.recv().await {
                if writer.write_all(line.as_bytes()).await.is_err()
                    || writer.write_all(b"\n").await.is_err()
                    || writer.flush().await.is_err()
                {
                    break;
                }
            }
        });
        let mut subs: HashMap<SubscriptionId, JoinHandle<()>> = HashMap::new();
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let req: RpcRequest = match serde_json::from_str(&line) {
                Ok(r) => r,
                Err(e) => {
                    send(
                        &out_tx,
                        Value::Null,
                        Err(RpcError::new(
                            code::PARSE_ERROR,
                            "parse_error",
                            e.to_string(),
                        )),
                    );
                    continue;
                }
            };
            let Some(id) = req.id.clone() else { continue };
            match req.method.as_str() {
                "events.subscribe" => {
                    let res = self.subscribe(req.params, &out_tx, &mut subs);
                    send(&out_tx, id, res);
                }
                "events.unsubscribe" => {
                    let res = params::<UnsubscribeParams>(req.params).map(|p| {
                        let ok = subs.remove(&p.subscription).map(|h| h.abort()).is_some();
                        json!(OkResult { ok })
                    });
                    send(&out_tx, id, res);
                }
                _ => {
                    // Calls can take a while (opening a CLI, an interrupt); never block the
                    // connection on one. Responses may arrive out of order; match by id.
                    let server = self.clone();
                    let out = out_tx.clone();
                    tokio::spawn(async move {
                        let res = server.call(&req.method, req.params).await;
                        send(&out, id, res);
                    });
                }
            }
        }
        for (_, h) in subs {
            h.abort();
        }
        drop(out_tx);
        let _ = writer_task.await;
        self.clients.fetch_sub(1, Ordering::Relaxed);
    }

    fn subscribe(
        &self,
        p: Value,
        out: &mpsc::UnboundedSender<String>,
        subs: &mut HashMap<SubscriptionId, JoinHandle<()>>,
    ) -> Result<Value, RpcError> {
        let p: SubscribeParams = params(p)?;
        let (cursor, mut rx) = self
            .mgr
            .subscribe(p.filter, p.after_cursor)
            .map_err(RpcError::from)?;
        let sub = SubscriptionId(format!(
            "sub_{}",
            self.next_sub.fetch_add(1, Ordering::Relaxed)
        ));
        // The response is queued before the forwarder starts, so it precedes every event.
        let result = json!(SubscribeResult {
            subscription: sub.clone(),
            cursor
        });
        let out = out.clone();
        let s = sub.clone();
        let handle = tokio::spawn(async move {
            while let Some(event) = rx.recv().await {
                let n = json!({
                    "jsonrpc": JSONRPC,
                    "method": EVENT_NOTIFICATION,
                    "params": EventNotification { subscription: s.clone(), event },
                });
                if out.send(n.to_string()).is_err() {
                    return;
                }
            }
        });
        subs.insert(sub, handle);
        Ok(result)
    }

    /// Dispatch one method (everything but subscribe/unsubscribe, which are per connection).
    pub async fn call(&self, method: &str, p: Value) -> Result<Value, RpcError> {
        let m = &self.mgr;
        match method {
            "providers.list" => ok(m.providers().await),
            "providers.probe" => {
                let p: ProbeParams = params(p)?;
                ok(m.probe(&p.provider, p.account.as_ref()).await?)
            }
            "accounts.list" => {
                let p: AccountsListParams = params_or_default(p)?;
                ok(m.accounts(p.provider.as_ref())?)
            }
            "accounts.add" => ok(m.add_account(params(p)?)?),
            "session.create" | "session.import"
                if p.get("source_policy").is_some_and(Value::is_null) =>
            {
                Err(RpcError::invalid_params("source_policy cannot be null"))
            }
            "session.import.status" => ok(m.import_status(&params::<ImportRef>(p)?.migration_id)?),
            "session.import.cancel" => ok(m.cancel_import(&params::<ImportRef>(p)?.migration_id)?),
            "session.import" if p.get("migration_id").is_some_and(Value::is_null) => {
                Err(RpcError::invalid_params("migration_id cannot be null"))
            }
            "session.import" => ok(m.import_session(params(p)?).await?),
            "session.create" => {
                // Never silently discard source identity and start an unrelated thread.
                if [
                    "migration_id",
                    "native_id",
                    "path",
                    "expected_turn_count",
                    "expected_last_turn_id",
                ]
                .iter()
                .any(|key| p.get(key).is_some())
                {
                    return Err(RpcError::invalid_params(
                        "use session.import for an existing thread",
                    ));
                }
                ok(m.create_session(params(p)?).await?)
            }
            "session.resume" => ok(m.resume_session(&params::<SessionRef>(p)?.session)?),
            "session.list" => ok(m.list_sessions(&params_or_default(p)?)?),
            "session.verify" => {
                let session = m.verify_session(&params::<SessionRef>(p)?.session).await?;
                ok(SessionDetail {
                    session,
                    pending: vec![],
                })
            }
            "session.get" => ok(m.get_session(&params::<SessionRef>(p)?.session)?),
            "session.close" => ok(m.close_session(&params::<SessionRef>(p)?.session).await?),
            "session.fork" => Err(RpcError::not_implemented(
                "session.fork is planned (continue a session on another provider with a summary)",
            )),
            "turn.start" => {
                let p: TurnStartParams = params(p)?;
                ok(m.start_turn(&p.session, p.input).await?)
            }
            "turn.steer" | "turn.interrupt"
                if p.get("expected_turn_id").is_some_and(Value::is_null) =>
            {
                Err(RpcError::invalid_params("expected_turn_id cannot be null"))
            }
            "turn.steer" => {
                let p: TurnSteerParams = params(p)?;
                match p.expected_turn_id {
                    Some(t) => ok(m.steer_turn(&p.session, p.input, &t).await?),
                    None => ok(m.steer(&p.session, p.input).await?),
                }
            }
            "turn.interrupt" => {
                let p: TurnInterruptParams = params(p)?;
                match p.expected_turn_id {
                    Some(t) => ok(m.interrupt_turn(&p.session, &t).await?),
                    None => ok(m.interrupt(&p.session).await?),
                }
            }
            "request.respond" => {
                let p: RespondParams = params(p)?;
                ok(m.respond(&p.request_id, p.decision, p.by).await?)
            }
            "events.read" => ok(m.read_events(&params(p)?)?),
            "usage.get" => {
                let p: UsageParams = params(p)?;
                ok(m.usage(&p.provider, p.account.as_ref())?)
            }
            "stop_all" => ok(m.stop_all().await),
            "daemon.status" => ok(DaemonStatus {
                capabilities: if m.supports_strict_codex() {
                    vec![
                        "codex.strict_resume.v1".into(),
                        "codex.import_barrier.v1".into(),
                        "codex.history_commitment.v1".into(),
                        "codex.verified_interrupt.v1".into(),
                        "codex.read_only_adoption.v1".into(),
                    ]
                } else {
                    vec![]
                },
                version: env!("CARGO_PKG_VERSION").into(),
                protocol: PROTOCOL_VERSION,
                pid: std::process::id(),
                started_at: self.started_at.clone(),
                socket: self.socket.as_ref().map(|s| s.display().to_string()),
                data_dir: self.data_dir.display().to_string(),
                live_sessions: m.live_count() as u32,
                clients: self.clients.load(Ordering::Relaxed),
                cursor: m.cursor(),
            }),
            other => Err(RpcError::method_not_found(other)),
        }
    }
}

fn ok<T: Serialize>(v: T) -> Result<Value, RpcError> {
    serde_json::to_value(v).map_err(|e| RpcError::internal(e.to_string()))
}

fn params<T: DeserializeOwned>(p: Value) -> Result<T, RpcError> {
    serde_json::from_value(p).map_err(|e| RpcError::invalid_params(e.to_string()))
}

fn params_or_default<T: DeserializeOwned + Default>(p: Value) -> Result<T, RpcError> {
    if p.is_null() {
        return Ok(T::default());
    }
    params(p)
}

fn send(out: &mpsc::UnboundedSender<String>, id: Value, res: Result<Value, RpcError>) {
    let resp = match res {
        Ok(result) => RpcResponse {
            jsonrpc: JSONRPC.into(),
            id,
            result: Some(result),
            error: None,
        },
        Err(error) => RpcResponse {
            jsonrpc: JSONRPC.into(),
            id,
            result: None,
            error: Some(error),
        },
    };
    if let Ok(s) = serde_json::to_string(&resp) {
        let _ = out.send(s);
    }
}

/// Bind the socket: 0600 in a 0700 dir. A live daemon on it is an error; a stale file is
/// removed.
pub async fn bind(path: &Path) -> anyhow::Result<UnixListener> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    if path.exists() {
        if UnixStream::connect(path).await.is_ok() {
            anyhow::bail!("aurigad is already running on {}", path.display());
        }
        std::fs::remove_file(path)?;
    }
    let l = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(l)
}

/// Serve until SIGINT/SIGTERM, or until stdin closes when serving stdio.
pub async fn run(mgr: SessionManager, opts: ServeOptions) -> anyhow::Result<()> {
    let listener = match &opts.socket {
        Some(path) => match bind(path).await {
            Ok(l) => Some(l),
            Err(e) if opts.stdio => {
                eprintln!("aurigad: not listening on the socket: {e}");
                None
            }
            Err(e) => return Err(e),
        },
        None => None,
    };
    let socket = listener.as_ref().and(opts.socket.clone());
    let server = Server::new(mgr.clone(), socket.clone(), opts.data_dir.clone());
    if let (Some(l), Some(path)) = (listener, &socket) {
        eprintln!(
            "aurigad: listening on {} (pid {})",
            path.display(),
            std::process::id()
        );
        let server = server.clone();
        tokio::spawn(async move {
            loop {
                match l.accept().await {
                    Ok((stream, _)) => {
                        let (r, w) = stream.into_split();
                        tokio::spawn(server.clone().connection(r, w));
                    }
                    Err(e) => eprintln!("aurigad: accept failed: {e}"),
                }
            }
        });
    }
    let stdio = async {
        if opts.stdio {
            server
                .clone()
                .connection(tokio::io::stdin(), tokio::io::stdout())
                .await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = stdio => {}
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    eprintln!("aurigad: stopping sessions");
    mgr.shutdown().await;
    if let Some(path) = &socket {
        let _ = std::fs::remove_file(path);
    }
    Ok(())
}
