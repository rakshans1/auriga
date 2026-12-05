//! A small JSON-RPC client for `aurigad` over its Unix socket.

use auriga_protocol::rpc::{EVENT_NOTIFICATION, EventNotification, JSONRPC, RpcError, RpcResponse};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Rpc(RpcError),
    #[error("bad response: {0}")]
    Decode(String),
    #[error("the daemon closed the connection")]
    Closed,
}

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<RpcResponse>>>>;

pub struct Client {
    tx: mpsc::UnboundedSender<String>,
    pending: Pending,
    next: AtomicU64,
    events: Option<mpsc::UnboundedReceiver<EventNotification>>,
}

impl Client {
    pub async fn connect(socket: &Path) -> Result<Self, ClientError> {
        let stream = UnixStream::connect(socket).await?;
        let (r, mut w) = stream.into_split();
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            while let Some(line) = rx.recv().await {
                if w.write_all(line.as_bytes()).await.is_err() || w.write_all(b"\n").await.is_err()
                {
                    break;
                }
            }
        });
        let pending: Pending = Arc::default();
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();
        let p = pending.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(r).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(v) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if v.get("method").and_then(Value::as_str) == Some(EVENT_NOTIFICATION) {
                    if let Ok(n) = serde_json::from_value::<EventNotification>(v["params"].clone())
                    {
                        let _ = ev_tx.send(n);
                    }
                    continue;
                }
                if let Ok(resp) = serde_json::from_value::<RpcResponse>(v)
                    && let Some(id) = resp.id.as_u64()
                    && let Some(w) = p.lock().unwrap_or_else(|e| e.into_inner()).remove(&id)
                {
                    let _ = w.send(resp);
                }
            }
            p.lock().unwrap_or_else(|e| e.into_inner()).clear();
        });
        Ok(Self {
            tx,
            pending,
            next: AtomicU64::new(1),
            events: Some(ev_rx),
        })
    }

    /// Event notifications from every subscription on this connection (once).
    pub fn take_events(&mut self) -> mpsc::UnboundedReceiver<EventNotification> {
        self.events.take().expect("events already taken")
    }

    pub async fn call_value(&self, method: &str, params: Value) -> Result<Value, ClientError> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, tx);
        let req = json!({ "jsonrpc": JSONRPC, "id": id, "method": method, "params": params });
        self.tx
            .send(req.to_string())
            .map_err(|_| ClientError::Closed)?;
        let resp = rx.await.map_err(|_| ClientError::Closed)?;
        match (resp.result, resp.error) {
            (_, Some(e)) => Err(ClientError::Rpc(e)),
            (Some(r), None) => Ok(r),
            (None, None) => Ok(Value::Null),
        }
    }

    pub async fn call<P: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: P,
    ) -> Result<R, ClientError> {
        let params =
            serde_json::to_value(params).map_err(|e| ClientError::Decode(e.to_string()))?;
        let v = self.call_value(method, params).await?;
        serde_json::from_value(v).map_err(|e| ClientError::Decode(e.to_string()))
    }
}
