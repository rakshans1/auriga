//! What [direnv](https://direnv.net) sets in a session's folder, as a terminal there has it at its prompt.
//!
//! direnv itself decides whether a folder's `.envrc` may run: auriga never allows one. The values stay in
//! memory: nothing that direnv or the `.envrc` prints is kept, since it could quote one.

use std::collections::BTreeMap;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

/// How it went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direnv {
    /// No `.envrc` at or above the folder, no direnv, or one that has nothing to set.
    Nothing,
    Loaded,
    /// Never allowed, or changed since.
    NotAllowed,
    Failed,
    TimedOut,
}

impl Direnv {
    /// Code and text of the notice for a session that has to do without.
    pub fn notice(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::Nothing | Self::Loaded => None,
            Self::NotAllowed => Some((
                "direnv_not_allowed",
                "direnv is not allowed to load this folder\u{2019}s .envrc, or the file has changed since it was, so Claude runs without what it sets. `direnv allow` in a terminal there allows it for the next start.",
            )),
            Self::Failed => Some((
                "direnv_failed",
                "direnv could not load this folder\u{2019}s .envrc, so Claude runs without what it sets.",
            )),
            Self::TimedOut => Some((
                "direnv_timeout",
                "direnv needs more than 30 s to load this folder\u{2019}s .envrc, so Claude runs without what it sets. Open a terminal in this folder once and let it finish there: then the next start has it.",
            )),
        }
    }
}

/// The first direnv on `path`. Not in a relative folder: that would be a project's own file, and
/// another one for each folder it is looked for from.
pub fn find(path: &str) -> Option<PathBuf> {
    path.split(':')
        .filter(|folder| folder.starts_with('/'))
        .find_map(|folder| crate::env::which("direnv", folder))
}

/// A variable's new value; `None` takes it away.
pub type Changes = BTreeMap<String, Option<String>>;

/// Run `direnv export json` in `cwd` on top of `base`. Blocking. Without an `.envrc` it starts nothing.
pub fn load(
    bin: &Path,
    cwd: &Path,
    base: &BTreeMap<String, String>,
    limit: Duration,
) -> (Direnv, Changes) {
    // `.env` counts only when the user's direnv is set so: then direnv says nothing about it.
    if !cwd
        .ancestors()
        .any(|d| d.join(".envrc").is_file() || d.join(".env").is_file())
    {
        return (Direnv::Nothing, Changes::new());
    }
    let Ok(mut child) = Command::new(bin)
        .args(["export", "json"])
        .current_dir(cwd)
        .env_clear()
        // With the state of an earlier load it would say only what has changed since.
        .envs(base.iter().filter(|(k, _)| !is_state(k)))
        // The path as the session has it: direnv remembers by path what is allowed.
        .env("PWD", cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
    else {
        return (Direnv::Failed, Changes::new());
    };
    let start = Instant::now();
    let (out, err) = (read_all(child.stdout.take()), read_all(child.stderr.take()));
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if start.elapsed() < limit => std::thread::sleep(Duration::from_millis(5)),
            _ => {
                end_in_time(&mut child, Duration::from_secs(1));
                return (Direnv::TimedOut, Changes::new());
            }
        }
    };
    // What the `.envrc` left running can hold the pipes open.
    let wait = Duration::from_millis(500);
    let out = out.recv_timeout(wait).unwrap_or_default();
    // Looked at here and thrown away.
    let err = err.recv_timeout(wait).unwrap_or_default();
    if !status.success() {
        let blocked = String::from_utf8_lossy(&err).contains("is blocked");
        let how = if blocked {
            Direnv::NotAllowed
        } else {
            Direnv::Failed
        };
        return (how, Changes::new());
    }
    let changes = match serde_json::from_slice::<Changes>(&out) {
        Ok(changes) => changes,
        Err(_) if out.iter().all(u8::is_ascii_whitespace) => Changes::new(),
        Err(_) => return (Direnv::Failed, Changes::new()),
    };
    if changes.keys().any(|k| !is_state(k)) {
        (Direnv::Loaded, changes)
    } else if has_error(&err) {
        // A file that bash cannot read ends well too, with nothing set. So does one that sets nothing
        // on purpose, or what the shell has already.
        (Direnv::Failed, Changes::new())
    } else {
        (Direnv::Nothing, Changes::new())
    }
}

/// Lay direnv's changes over a Claude session's environment: they come after the shell's, as at a
/// prompt, and `PATH` and the language count here. What chooses Claude's account, its endpoint or its
/// home stays as the session has it, and so does every other variable in `own`: the client gave it, for
/// example to say whose session this is. Returns the names whose values are direnv's.
pub fn apply(
    env: &mut BTreeMap<String, String>,
    own: &BTreeMap<String, String>,
    changes: Changes,
) -> Vec<String> {
    env.retain(|k, _| !is_state(k));
    let mut set = Vec::new();
    for (k, v) in changes {
        let language = k == "LANG" || k.starts_with("LC_");
        let stays = k == "HOME" || crate::env::stays_in_shell(&k) || own.contains_key(&k);
        if k != "PATH" && !language && stays {
            continue;
        }
        match v {
            Some(v) => {
                if k != "PATH" {
                    set.push(k.clone());
                }
                env.insert(k, v);
            }
            None if k == "PATH" => {}
            None => {
                env.remove(&k);
            }
        }
    }
    set
}

/// What direnv remembers of a load; `DIRENV_DIFF` holds the values again. Not the user's settings for
/// it, such as `DIRENV_CONFIG`.
fn is_state(name: &str) -> bool {
    [
        "DIRENV_DIR",
        "DIRENV_FILE",
        "DIRENV_DIFF",
        "DIRENV_WATCHES",
        "DIRENV_DUMP_FILE_PATH",
    ]
    .contains(&name)
}

/// What bash says about a file it cannot run. direnv's own lines begin with its name, after a colour.
fn has_error(stderr: &[u8]) -> bool {
    String::from_utf8_lossy(stderr).lines().any(|line| {
        let line = match line.strip_prefix("\u{1b}[") {
            Some(rest) => rest.split_once('m').map_or(rest, |(_, text)| text),
            None => line,
        };
        !line.trim().is_empty() && !line.starts_with("direnv: ")
    })
}

fn read_all(pipe: Option<impl Read + Send + 'static>) -> Receiver<Vec<u8>> {
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        let mut all = Vec::new();
        if let Some(mut pipe) = pipe {
            let _ = pipe.read_to_end(&mut all);
        }
        let _ = tx.send(all);
    });
    rx
}

/// What it began can put its files away first.
fn end_in_time(child: &mut Child, grace: Duration) {
    signal_group(child, "-TERM");
    let end = Instant::now() + grace;
    while matches!(child.try_wait(), Ok(None)) && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(20));
    }
    end_group(child);
}

fn signal_group(child: &Child, signal: &str) {
    let _ = Command::new("/bin/kill")
        .args([signal, "--", &format!("-{}", child.id())])
        .stderr(Stdio::null())
        .status();
}

/// With everything it began: they are one process group.
pub(crate) fn end_group(child: &mut Child) {
    signal_group(child, "-KILL");
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);

    /// A folder with an `.envrc` and a stand-in for direnv that runs `script`.
    fn folder(script: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("direnv");
        crate::env::tests::program(&bin, &format!("touch \"$STARTED\"\n{script}"));
        std::fs::create_dir_all(dir.path().join("garden/beds")).unwrap();
        std::fs::write(dir.path().join("garden/.envrc"), "export A=1\n").unwrap();
        (dir, bin)
    }

    fn base(dir: &tempfile::TempDir) -> BTreeMap<String, String> {
        [
            ("PATH", "/usr/bin:/bin"),
            ("DIRENV_DIFF", "old"),
            ("STARTED", dir.path().join("started").to_str().unwrap()),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .into()
    }

    #[test]
    fn what_it_sets_lies_over_the_shells() {
        let (dir, bin) = folder(
            r#"[ "$1 $2 $DIRENV_CONFIG" = 'export json /mine' ] && [ -z "$DIRENV_DIFF" ] || exit 9
echo 'loading, KEY=seeds-secret' >&2
printf '{"PATH":"%s/bin:%s","LANG":"de","GONE":null,"HOME":"/else","ANTHROPIC_API_KEY":"pays","CLAUDE_CONFIG_DIR":"/c","TERM":"dumb","DIRENV_DIFF":"new","WHOSE":"other","SHELL":null}' "$PWD" "$PATH""#,
        );
        let cwd = dir.path().join("garden/beds");
        let mut env = base(&dir);
        env.extend(
            [("GONE", "1"), ("HOME", "/h"), ("DIRENV_CONFIG", "/mine")]
                .map(|(k, v)| (k.into(), v.into())),
        );
        // What the client gave.
        let own = [("WHOSE", "mine"), ("SHELL", "/bin/zsh"), ("LANG", "en")]
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .into();
        env.extend(Clone::clone(&own));
        let (how, changes) = load(&bin, &cwd, &env, LIMIT);
        assert_eq!(how, Direnv::Loaded);
        assert_eq!(apply(&mut env, &own, changes), ["DIRENV_DIFF", "LANG"]);
        assert!(
            env["WHOSE"] == "mine" && env["SHELL"] == "/bin/zsh" && env["DIRENV_CONFIG"] == "/mine"
        );
        assert_eq!(env["PATH"], format!("{}/bin:/usr/bin:/bin", cwd.display()));
        assert_eq!(
            (
                env["LANG"].as_str(),
                env["HOME"].as_str(),
                env["DIRENV_DIFF"].as_str()
            ),
            ("de", "/h", "new")
        );
        for out in ["GONE", "ANTHROPIC_API_KEY", "CLAUDE_CONFIG_DIR", "TERM"] {
            assert!(!env.contains_key(out), "{out}");
        }
    }

    #[test]
    fn it_is_looked_for_in_absolute_folders() {
        let (dir, bin) = folder("");
        // The same folder, as seen from where this test runs.
        let here = std::env::current_dir().unwrap();
        let up = "../".repeat(here.components().count() - 1);
        let absolute = dir.path().display().to_string();
        let relative = format!("{up}{}", absolute.trim_start_matches('/'));
        assert!(Path::new(&relative).join("direnv").is_file());
        assert_eq!(
            find(&format!("{relative}:/nonexistent:{absolute}")),
            Some(bin)
        );
        assert_eq!(find(&relative), None);
    }

    #[test]
    fn without_an_envrc_nothing_starts() {
        let (dir, bin) = folder("echo '{\"A\":\"1\"}'");
        let (how, changes) = load(&bin, dir.path(), &base(&dir), LIMIT);
        assert!(
            how == Direnv::Nothing && changes.is_empty() && !dir.path().join("started").exists()
        );
        assert!(how.notice().is_none());
    }

    #[test]
    fn what_goes_wrong_has_a_name_and_sets_nothing() {
        let marks = "echo '{\"DIRENV_DIR\":\"-/garden\"}'";
        for (script, expected) in [
            (
                format!("{marks}; echo 'error .envrc is blocked. KEY=seeds-secret' >&2; exit 1"),
                Direnv::NotAllowed,
            ),
            (
                format!("{marks}; echo KEY=seeds-secret >&2; exit 1"),
                Direnv::Failed,
            ),
            // As the real one does for a file with a syntax error.
            (
                format!(
                    "printf '\\033[0mdirenv: loading .envrc\\n./.envrc:1: syntax error: seeds-secret\\n' >&2; {marks}"
                ),
                Direnv::Failed,
            ),
            ("echo no json".to_owned(), Direnv::Failed),
        ] {
            let (dir, bin) = folder(&script);
            let (how, changes) = load(&bin, &dir.path().join("garden"), &base(&dir), LIMIT);
            assert!(how == expected && changes.is_empty(), "{script}: {how:?}");
            assert!(!how.notice().unwrap().1.contains("seeds-secret"));
        }
        let (dir, _) = folder("");
        let (how, _) = load(
            Path::new("/nonexistent"),
            &dir.path().join("garden"),
            &base(&dir),
            LIMIT,
        );
        assert_eq!(how, Direnv::Failed);
        // One that sets nothing, or what the shell has already, is no failure.
        let (dir, bin) = folder(&format!(
            "printf '\\033[0mdirenv: loading .envrc\\n' >&2; {marks}"
        ));
        let (how, _) = load(&bin, &dir.path().join("garden"), &base(&dir), LIMIT);
        assert_eq!(how, Direnv::Nothing);
    }

    #[test]
    fn one_that_hangs_has_a_limit() {
        let (dir, bin) = folder("exec sleep 31");
        let start = Instant::now();
        let limit = Duration::from_millis(500);
        let (how, changes) = load(&bin, &dir.path().join("garden"), &base(&dir), limit);
        assert!(how == Direnv::TimedOut && changes.is_empty());
        assert!(start.elapsed() >= limit && start.elapsed() < Duration::from_secs(20));
    }

    #[test]
    fn the_end_comes_to_all_it_began_and_leaves_time_to_tidy_up() {
        let (dir, bin) = folder(
            "trap ': > \"$STARTED-tidy\"; exit' TERM; (trap '' TERM; exec sleep 31) & echo $! > \"$STARTED-child\"; wait",
        );
        let file = |name: &str| dir.path().join(name);
        let until = |what: &str, done: &dyn Fn() -> bool| {
            let start = Instant::now();
            while !done() {
                assert!(start.elapsed() < Duration::from_secs(30), "{what}");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        let mut child = Command::new(&bin)
            .envs(base(&dir))
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = || std::fs::read_to_string(file("started-child")).unwrap_or_default();
        // On a busy machine it can take seconds until it runs.
        until("it never ran", &|| pid().ends_with('\n'));
        end_in_time(&mut child, Duration::from_secs(20));
        assert!(file("started-tidy").exists(), "no time to tidy up");
        let pid = pid();
        until("its child runs on", &|| {
            !Command::new("/bin/kill")
                .args(["-0", pid.trim()])
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        });
    }
}
