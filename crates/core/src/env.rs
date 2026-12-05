//! The environment every provider CLI is started with.
//!
//! - `PATH` comes from the user's login shell (`$SHELL -ilc`, 5 s timeout, cached), so a
//!   daemon started by a GUI app finds the same binaries as a terminal.
//! - Provider API-key variables are removed unless the session opts in, so the CLI runs on
//!   the user's subscription sign-in.
//! - `CLAUDE_CODE_ENTRYPOINT` names the consumer.
//! - Variables a parent Claude Code session sets for its own children are removed.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// API-key variables removed by default. Any other `*_API_KEY` is removed too.
pub const API_KEY_VARS: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "OPENAI_API_KEY",
    "CODEX_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "XAI_API_KEY",
    "GROQ_API_KEY",
    "OPENROUTER_API_KEY",
];

/// Variables a parent Claude Code process sets that must not leak into a session.
pub const PARENT_SESSION_VARS: &[&str] = &[
    "CLAUDECODE",
    "CLAUDE_CODE_ENTRYPOINT",
    "CLAUDE_CODE_SSE_PORT",
    "CLAUDE_CODE_SESSION_ID",
];

const PATH_MARKER: &str = "__AURIGA_PATH__=";

pub fn is_api_key_var(name: &str) -> bool {
    API_KEY_VARS.contains(&name) || name.ends_with("_API_KEY")
}

/// Options for [`build`].
#[derive(Debug, Clone, Default)]
pub struct EnvOptions {
    /// `CLAUDE_CODE_ENTRYPOINT` value; the consumer's name.
    pub consumer: String,
    /// Keep API-key variables.
    pub allow_api_keys: bool,
    /// `PATH` to use; `None` keeps the base `PATH`.
    pub path: Option<String>,
    /// Set last, after stripping.
    pub extra: Vec<(String, String)>,
}

/// Build a child environment from `base` (usually `std::env::vars()`).
pub fn build(
    base: impl IntoIterator<Item = (String, String)>,
    opts: &EnvOptions,
) -> BTreeMap<String, String> {
    let mut env: BTreeMap<String, String> = base
        .into_iter()
        .filter(|(k, _)| !PARENT_SESSION_VARS.contains(&k.as_str()))
        .filter(|(k, _)| opts.allow_api_keys || !is_api_key_var(k))
        .collect();
    if let Some(p) = &opts.path {
        env.insert("PATH".into(), p.clone());
    }
    if !opts.consumer.is_empty() {
        env.insert("CLAUDE_CODE_ENTRYPOINT".into(), opts.consumer.clone());
    }
    for (k, v) in &opts.extra {
        env.insert(k.clone(), v.clone());
    }
    env
}

/// The login shell's `PATH`, computed once per process. `None` if the shell failed or timed
/// out; callers fall back to the inherited `PATH`.
pub fn login_path() -> Option<String> {
    static CACHE: OnceLock<Option<String>> = OnceLock::new();
    CACHE
        .get_or_init(|| {
            let shell = std::env::var("SHELL").unwrap_or_else(|_| "/bin/zsh".into());
            login_path_from(&shell, Duration::from_secs(5))
        })
        .clone()
}

/// Run `shell -ilc 'echo MARKER$PATH'` with a timeout and parse the marked line (rc files may
/// print other things).
pub fn login_path_from(shell: &str, timeout: Duration) -> Option<String> {
    let mut child = Command::new(shell)
        .args(["-ilc", &format!("echo \"{PATH_MARKER}$PATH\"")])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if start.elapsed() < timeout => std::thread::sleep(Duration::from_millis(20)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    let mut out = String::new();
    child.stdout.take()?.read_to_string(&mut out).ok()?;
    parse_marked_path(&out)
}

fn parse_marked_path(out: &str) -> Option<String> {
    out.lines()
        .rev()
        .find_map(|l| l.trim().strip_prefix(PATH_MARKER))
        .map(str::to_owned)
        .filter(|p| !p.is_empty())
}

/// Find `bin` on `path` (colon-separated). Absolute or relative paths with a slash are
/// returned as-is if they exist.
pub fn which(bin: &str, path: &str) -> Option<PathBuf> {
    if bin.contains('/') {
        let p = PathBuf::from(bin);
        return is_executable(&p).then_some(p);
    }
    path.split(':')
        .filter(|d| !d.is_empty())
        .map(|d| Path::new(d).join(bin))
        .find(|p| is_executable(p))
}

fn is_executable(p: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(p)
        .map(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_keys_and_parent_vars() {
        let base = vec![
            ("HOME".to_string(), "/h".to_string()),
            ("ANTHROPIC_API_KEY".into(), "sk".into()),
            ("SOME_VENDOR_API_KEY".into(), "x".into()),
            ("CLAUDECODE".into(), "1".into()),
            ("CLAUDE_CODE_ENTRYPOINT".into(), "cli".into()),
            ("PATH".into(), "/usr/bin".into()),
        ];
        let env = build(
            base.clone(),
            &EnvOptions {
                consumer: "worklog".into(),
                path: Some("/opt/bin:/usr/bin".into()),
                ..Default::default()
            },
        );
        assert_eq!(env.get("HOME").unwrap(), "/h");
        assert!(!env.contains_key("ANTHROPIC_API_KEY"));
        assert!(!env.contains_key("SOME_VENDOR_API_KEY"));
        assert!(!env.contains_key("CLAUDECODE"));
        assert_eq!(env.get("CLAUDE_CODE_ENTRYPOINT").unwrap(), "worklog");
        assert_eq!(env.get("PATH").unwrap(), "/opt/bin:/usr/bin");
        let kept = build(
            base,
            &EnvOptions {
                allow_api_keys: true,
                ..Default::default()
            },
        );
        assert_eq!(kept.get("ANTHROPIC_API_KEY").unwrap(), "sk");
    }

    #[test]
    fn parses_marked_path_after_noise() {
        let out = "Welcome!\n__AURIGA_PATH__=/a:/b\n";
        assert_eq!(parse_marked_path(out).unwrap(), "/a:/b");
        assert_eq!(parse_marked_path("nothing"), None);
    }

    #[test]
    fn login_shell_times_out() {
        // /bin/sh -ilc with a sleeping command would hang; a nonexistent shell fails fast.
        assert_eq!(
            login_path_from("/nonexistent/shell", Duration::from_millis(100)),
            None
        );
        let p = login_path_from("/bin/sh", Duration::from_secs(5));
        assert!(p.is_some_and(|p| p.contains('/')));
    }

    #[test]
    fn which_finds_sh() {
        assert!(which("sh", "/nonexistent:/bin").is_some());
        assert!(which("definitely-not-a-binary", "/bin").is_none());
    }
}
