//! The environment every provider CLI is started with.
//!
//! - `PATH` comes from the user's login shell (`$SHELL -ilc`, 5 s timeout, cached), so a
//!   daemon started by a GUI app finds the same binaries as a terminal.
//! - Provider API-key variables are removed unless the session opts in, so the CLI runs on
//!   the user's subscription sign-in.
//! - `CLAUDE_CODE_ENTRYPOINT` names the consumer.
//! - Variables a parent Claude Code session sets for its own children are removed.
//! - A Claude session can ask for what the user's interactive shell exports (`Policy::claude_shell_env`).
//!   It is read again for every start ([`shell_exports`]), only ever added ([`add_shell_exports`]), and
//!   never stored or logged. What direnv sets in the folder comes on top ([`crate::direnv`]).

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

const ENV_MARKER: &[u8] = b"__AURIGA_ENV__\0";
/// After the last variable, which ends with a NUL of its own.
const ENV_END: &[u8] = b"\0__AURIGA_ENV_END__\0";

/// What the user's interactive login shell exports when it starts in `cwd`, as a terminal there
/// would have it. `base` is the environment the shell itself gets. `None` if the shell failed or
/// timed out. Blocking: it runs the user's start files.
pub fn shell_exports(
    shell: &str,
    cwd: &Path,
    base: &BTreeMap<String, String>,
    timeout: Duration,
) -> Option<BTreeMap<String, String>> {
    use std::os::unix::process::CommandExt;
    let start = Instant::now();
    let mut child = Command::new(shell)
        .args([
            "-ilc",
            "printf '__AURIGA_ENV__\\0'; /usr/bin/env -0; printf '__AURIGA_ENV_END__\\0'",
        ])
        .current_dir(cwd)
        .env_clear()
        .envs(base)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .ok()?;
    // Beside the wait, since something the start files left running can hold the pipe open. The end
    // mark says that all is there: half a value would look like a whole one.
    let mut out = child.stdout.take()?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut all = Vec::new();
        let mut chunk = [0u8; 16 * 1024];
        loop {
            match out.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => all.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
            if let Some(vars) = parse_exports(&all) {
                let _ = tx.send(vars);
                break;
            }
        }
    });
    let vars = rx.recv_timeout(timeout).ok();
    if vars.is_none() {
        crate::direnv::end_group(&mut child);
        return None;
    }
    // Nobody waits for what the shell does when it ends.
    std::thread::spawn(move || {
        while matches!(child.try_wait(), Ok(None)) && start.elapsed() < timeout {
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = child.kill();
        let _ = child.wait();
    });
    vars
}

/// `None` until the end mark is there.
fn parse_exports(out: &[u8]) -> Option<BTreeMap<String, String>> {
    let find = |text: &[u8], mark: &[u8]| text.windows(mark.len()).rposition(|w| w == mark);
    let end = find(out, ENV_END)?;
    let at = find(&out[..end], ENV_MARKER)? + ENV_MARKER.len();
    let vars: BTreeMap<String, String> = out[at..end]
        .split(|b| *b == 0)
        .filter_map(|entry| std::str::from_utf8(entry).ok()?.split_once('='))
        .filter(|(k, _)| !k.is_empty())
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    (!vars.is_empty()).then_some(vars)
}

/// Whether a variable of the shell stays out of a Claude session: it is about the shell or its
/// terminal, or it decides which account and endpoint Claude uses, which the session says itself.
pub(crate) fn stays_in_shell(name: &str) -> bool {
    const SHELLS_OWN: &[&str] = &[
        "_",
        "SHLVL",
        "PWD",
        "OLDPWD",
        "PATH",
        "TERM",
        "TERMINFO",
        "COLORTERM",
        "COLUMNS",
        "LINES",
        "TTY",
        "GPG_TTY",
        "WINDOWID",
        "STY",
        "TMUX",
        "TMUX_PANE",
        "PS1",
        "PROMPT",
    ];
    SHELLS_OWN.contains(&name)
        || ["TERM_PROGRAM", "GHOSTTY_", "P9K_", "ANTHROPIC_", "CLAUDE"]
            .iter()
            .any(|p| name.starts_with(p))
}

/// Add the shell's variables to a Claude session's environment. What is there already stays, except
/// `PATH`: the start files add to the one they got, so theirs is a terminal's. Folders that they
/// dropped come last. Returns the names of those it added, without `PATH`.
pub fn add_shell_exports(
    env: &mut BTreeMap<String, String>,
    shell: BTreeMap<String, String>,
) -> Vec<String> {
    let mut added = Vec::new();
    if let Some(theirs) = shell.get("PATH").filter(|p| !p.is_empty()) {
        let own = env.get("PATH").map(String::as_str).unwrap_or_default();
        // An empty one would mean the folder that a command runs in.
        let mut folders: Vec<&str> = theirs.split(':').filter(|f| !f.is_empty()).collect();
        for folder in own.split(':').filter(|f| !f.is_empty()) {
            if !folders.contains(&folder) {
                folders.push(folder);
            }
        }
        let path = folders.join(":");
        env.insert("PATH".into(), path);
    }
    for (k, v) in shell {
        if !stays_in_shell(&k) && !env.contains_key(&k) {
            added.push(k.clone());
            env.insert(k, v);
        }
    }
    added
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
pub(crate) mod tests {
    use super::*;

    /// A program of a test's own. Another process writes it: a file that this one had open can be in the
    /// hands of a child that another test is just starting, and then it does not run ("text file busy").
    pub(crate) fn program(file: &Path, text: &str) {
        let wrote = Command::new("/bin/sh")
            .args([
                "-c",
                "printf '#!/bin/sh\\n%s\\n' \"$2\" > \"$1\" && chmod 700 \"$1\"",
                "sh",
            ])
            .arg(file)
            .arg(text)
            .status();
        assert!(wrote.unwrap().success());
    }

    /// A stand-in for the user's shell: start files that print, export, and then the command.
    fn fake_shell(dir: &Path, start: &str) -> String {
        let file = dir.join("shell");
        program(&file, &format!("{start}\neval \"$2\""));
        file.display().to_string()
    }

    #[test]
    fn the_shell_adds_its_exports_and_changes_only_path() {
        let dir = tempfile::tempdir().unwrap();
        let shell = fake_shell(
            dir.path(),
            "echo 'Welcome'; export SEEDS_API_KEY='a=b\nc'; export HOME=/elsewhere HERE=\"$(pwd -P)\" PATH=/odd::/usr/bin:/bin:\n\
             export ANTHROPIC_API_KEY=pays ANTHROPIC_BASE_URL=x CLAUDE_CODE_USE_BEDROCK=1 TERM=dumb TERM_PROGRAM=x SHLVL=9 BIG=$(printf '%0100000d' 1)",
        );
        let mut env = BTreeMap::from([
            ("HOME".to_owned(), "/h".to_owned()),
            ("PATH".to_owned(), "/given:/usr/bin:/bin".to_owned()),
        ]);
        let got = shell_exports(&shell, dir.path(), &env, Duration::from_secs(10)).unwrap();
        let added = add_shell_exports(&mut env, got);
        assert!(added.contains(&"BIG".to_owned()) && !added.contains(&"HOME".to_owned()));
        assert_eq!(env["SEEDS_API_KEY"], "a=b\nc");
        assert_eq!(env["BIG"].len(), 100_000);
        let here = std::fs::canonicalize(dir.path()).unwrap();
        assert_eq!(env["HERE"], here.display().to_string());
        assert_eq!(
            (env["HOME"].as_str(), env["PATH"].as_str()),
            ("/h", "/odd:/usr/bin:/bin:/given")
        );
        for out in [
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_BASE_URL",
            "CLAUDE_CODE_USE_BEDROCK",
            "TERM",
            "TERM_PROGRAM",
            "SHLVL",
            "PWD",
        ] {
            assert!(!env.contains_key(out), "{out}");
        }
    }

    #[test]
    fn a_shell_that_hangs_or_fails_gives_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let base = BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]);
        let start = Instant::now();
        let hangs = fake_shell(dir.path(), "sleep 20");
        assert!(shell_exports(&hangs, dir.path(), &base, Duration::from_millis(300)).is_none());
        assert!(start.elapsed() < Duration::from_secs(5));
        let fails = fake_shell(dir.path(), "exit 3");
        assert!(shell_exports(&fails, dir.path(), &base, Duration::from_secs(5)).is_none());
        // A start file that leaves something running holds nobody up.
        let leaves = fake_shell(dir.path(), "export A=1; sleep 20 &");
        let start = Instant::now();
        let got = shell_exports(&leaves, dir.path(), &base, Duration::from_secs(5)).unwrap();
        assert!(got["A"] == "1" && start.elapsed() < Duration::from_secs(5));
        // Nor does one that takes long to end.
        let file = fake_shell(dir.path(), "export A=1; trap 'sleep 20' EXIT");
        let start = Instant::now();
        let got = shell_exports(&file, dir.path(), &base, Duration::from_secs(5)).unwrap();
        assert!(got["A"] == "1" && start.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn cut_off_exports_are_none() {
        let whole = b"Hi__AURIGA_ENV__\0A=1\0KEY=long\0__AURIGA_ENV_END__\0later";
        assert_eq!(parse_exports(whole).unwrap()["KEY"], "long");
        for cut in 0..whole.len() - 5 {
            assert_eq!(parse_exports(&whole[..cut]), None, "{cut}");
        }
    }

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
