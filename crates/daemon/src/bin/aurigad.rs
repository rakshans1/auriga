use auriga_daemon::{ServeOptions, default_socket, home_dir, serve};
use clap::Parser;
use std::path::PathBuf;
use std::time::Duration;

/// auriga's daemon: drives coding-agent CLIs as headless sessions and serves JSON-RPC 2.0
/// (newline-delimited) on a Unix socket and, with --stdio, on stdin/stdout.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Unix socket path [default: $AURIGA_SOCKET or ~/.auriga/aurigad.sock]
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Do not listen on a socket (stdio only).
    #[arg(long)]
    no_socket: bool,
    /// Serve one client on stdin/stdout; exit when stdin closes.
    #[arg(long)]
    stdio: bool,
    /// Data directory for the store [default: $AURIGA_HOME or ~/.auriga]
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Default consumer name (CLAUDE_CODE_ENTRYPOINT) for sessions without a consumer label.
    #[arg(long, default_value = "auriga")]
    consumer: String,
    /// Stop an idle CLI process after this many seconds; the next turn resumes it.
    #[arg(long, default_value_t = 300)]
    idle_timeout: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a = Args::parse();
    serve(ServeOptions {
        socket: if a.no_socket {
            None
        } else {
            Some(a.socket.unwrap_or_else(default_socket))
        },
        stdio: a.stdio,
        data_dir: a.data_dir.unwrap_or_else(home_dir),
        consumer: a.consumer,
        idle_timeout: Duration::from_secs(a.idle_timeout),
    })
    .await
}
