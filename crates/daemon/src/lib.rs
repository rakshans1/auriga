//! `aurigad`: one [`SessionManager`] behind JSON-RPC 2.0, served on a Unix socket (many
//! clients) and optionally on stdio. Framing is newline-delimited JSON. See docs/protocol.md.

pub mod client;
pub mod server;

use auriga_core::{ManagerConfig, SessionManager};
use auriga_driver_claude::ClaudeDriver;
use auriga_driver_codex::CodexDriver;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// `$AURIGA_HOME`, else `~/.auriga`.
pub fn home_dir() -> PathBuf {
    if let Some(h) = std::env::var_os("AURIGA_HOME") {
        return PathBuf::from(h);
    }
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    home.join(".auriga")
}

/// `$AURIGA_SOCKET`, else `<home>/aurigad.sock`.
pub fn default_socket() -> PathBuf {
    std::env::var_os("AURIGA_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|| home_dir().join("aurigad.sock"))
}

#[derive(Debug, Clone)]
pub struct ServeOptions {
    /// Unix socket to listen on; `None` serves stdio only.
    pub socket: Option<PathBuf>,
    /// Also serve one client on stdin/stdout; the daemon exits when stdin closes.
    pub stdio: bool,
    pub data_dir: PathBuf,
    pub consumer: String,
    pub idle_timeout: Duration,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            socket: Some(default_socket()),
            stdio: false,
            data_dir: home_dir(),
            consumer: "auriga".into(),
            idle_timeout: Duration::from_secs(300),
        }
    }
}

/// The drivers this build ships.
pub fn drivers() -> Vec<Arc<dyn auriga_core::Driver>> {
    let claude = match std::env::var_os("AURIGA_CLAUDE_BIN") {
        Some(b) => ClaudeDriver::with_bin(PathBuf::from(b)),
        None => ClaudeDriver::new(),
    };
    let codex = match std::env::var_os("AURIGA_CODEX_BIN") {
        Some(b) => CodexDriver::with_bin(PathBuf::from(b)),
        None => CodexDriver::new(),
    };
    let mut drivers: Vec<Arc<dyn auriga_core::Driver>> = vec![Arc::new(claude), Arc::new(codex)];
    drivers.extend(
        auriga_driver_acp::AcpDriver::all()
            .into_iter()
            .map(|d| Arc::new(d) as Arc<dyn auriga_core::Driver>),
    );
    drivers
}

/// Start the manager and serve until a signal (or stdin EOF in stdio mode).
pub async fn serve(opts: ServeOptions) -> anyhow::Result<()> {
    let mut cfg = ManagerConfig::new(&opts.data_dir);
    cfg.consumer = opts.consumer.clone();
    cfg.idle_timeout = opts.idle_timeout;
    let mgr = SessionManager::start(cfg, drivers()).await?;
    server::run(mgr, opts).await
}
