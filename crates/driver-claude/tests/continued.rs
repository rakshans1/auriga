//! Continuing a native session auriga did not create, against the fake-claude binary.

use auriga_core::{CoreError, ManagerConfig, SessionManager};
use auriga_driver_claude::ClaudeDriver;
use auriga_protocol::rpc::*;
use auriga_protocol::*;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;

async fn manager(dir: &Path, env: &[(&str, &str)], idle: Duration) -> SessionManager {
    let cfg = config(dir, env, idle);
    let driver = Arc::new(ClaudeDriver::with_bin(env!("CARGO_BIN_EXE_fake-claude")));
    SessionManager::start(cfg, vec![driver]).await.unwrap()
}

fn config(dir: &Path, env: &[(&str, &str)], idle: Duration) -> ManagerConfig {
    let mut cfg = ManagerConfig::new(dir.join("data"));
    cfg.path = Some("/usr/bin:/bin".into());
    let mut base = vec![
        ("HOME".into(), dir.display().to_string()),
        (
            "FAKE_CLAUDE_ARGV_LOG".into(),
            dir.join("argv").display().to_string(),
        ),
        (
            "FAKE_CLAUDE_LOG".into(),
            dir.join("stdin").display().to_string(),
        ),
    ];
    base.extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    cfg.base_env = Some(base);
    cfg.idle_timeout = idle;
    cfg.clear_timeout = Duration::from_millis(1500);
    cfg.configure_timeout = Duration::from_millis(400);
    cfg
}

fn params(dir: &Path, resume: &str) -> SessionCreateParams {
    serde_json::from_value(serde_json::json!({
        "provider": "claude", "cwd": dir, "resume": resume,
    }))
    .unwrap()
}

fn events(m: &SessionManager, id: &SessionId) -> Receiver<Event> {
    let filter = EventFilter {
        sessions: vec![id.clone()],
        types: vec![],
    };
    m.subscribe(filter, Some(0)).unwrap().1
}

async fn until(rx: &mut Receiver<Event>, pred: impl Fn(&EventBody) -> bool) -> Event {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let e = rx.recv().await.expect("event stream closed");
            if pred(&e.body) {
                return e;
            }
        }
    })
    .await
    .expect("timed out")
}

fn terminal(b: &EventBody) -> bool {
    matches!(b, EventBody::TurnTerminal { .. })
}

const LONG: Duration = Duration::from_secs(300);

#[tokio::test]
async fn continues_the_same_native_session_across_a_restart_and_releases_it() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000001";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[], LONG).await;
    let s = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    assert!(s.continued && s.live && s.turns == 0);
    assert_eq!(s.native_id.as_deref(), Some(NATIVE));
    let argv = std::fs::read_to_string(dir.path().join("argv")).unwrap();
    assert!(argv.contains(&format!("--resume\n{NATIVE}")));
    // One owner at a time.
    let again = m.create_session(params(dir.path(), NATIVE)).await;
    assert!(matches!(again, Err(CoreError::InvalidState(_))));
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("one")).await.unwrap();
    until(&mut rx, terminal).await;
    m.shutdown().await;
    drop(m);

    let m = manager(dir.path(), &[], LONG).await;
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("two")).await.unwrap();
    until(&mut rx, terminal).await;
    until(&mut rx, terminal).await;
    assert_eq!(
        m.get_session(&s.id).unwrap().session.native_id.as_deref(),
        Some(NATIVE)
    );
    let ended = m.close_session(&s.id).await.unwrap();
    assert!(ended.state == SessionState::Ended && !ended.live);
    // Released for good: only a new binding may write again.
    assert!(m.resume_session(&s.id).is_err());
    assert!(m.start_turn(&s.id, Input::text("late")).await.is_err());
    let next = m.create_session(params(dir.path(), NATIVE)).await.unwrap();
    assert_ne!(next.session.id, s.id);
}

/// A session that asks for it gets what the user's shell exports in its folder, at each start anew, and
/// neither the database nor an event ever holds a value.
#[tokio::test]
async fn the_shells_variables_reach_claude_and_are_never_stored() {
    use std::os::unix::fs::PermissionsExt;
    const NATIVE: &str = "11111111-2222-4333-8444-0000000000e1";
    let dir = tempfile::tempdir().unwrap();
    let shell = dir.path().join("shell");
    let write = |value: &str| {
        let text = format!(
            "#!/bin/sh\necho hello\nexport SEEDS_API_KEY={value} ANTHROPIC_API_KEY=pays HOME=/elsewhere\neval \"$2\"\n"
        );
        std::fs::write(&shell, text).unwrap();
        std::fs::set_permissions(&shell, std::fs::Permissions::from_mode(0o700)).unwrap();
    };
    let (shell_path, log) = (
        shell.display().to_string(),
        dir.path().join("env").display().to_string(),
    );
    let env = [
        ("SHELL", shell_path.as_str()),
        ("FAKE_CLAUDE_ENV_LOG", log.as_str()),
    ];
    let seen = || std::fs::read_to_string(dir.path().join("env")).unwrap();

    write("first-secret");
    let m = manager(dir.path(), &env, LONG).await;
    assert!(m.capabilities().iter().any(|c| c == "claude.shell_env.v1"));
    // Without the wish nothing changes.
    let plain = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    assert!(!seen().contains("SEEDS_API_KEY"));
    m.close_session(&plain.id).await.unwrap();

    let mut p = params(dir.path(), NATIVE);
    p.policy.claude_shell_env = true;
    let s = m.create_session(p).await.unwrap().session;
    let home = format!("HOME={}\n", dir.path().display());
    assert!(seen().contains("SEEDS_API_KEY=first-secret") && seen().contains(&home));
    assert!(
        !seen().contains("ANTHROPIC_API_KEY"),
        "it would change who pays"
    );
    m.shutdown().await;
    drop(m);

    // A later start reads the shell again.
    write("second-secret");
    let m = manager(dir.path(), &env, LONG).await;
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("two")).await.unwrap();
    until(&mut rx, terminal).await;
    assert!(seen().contains("SEEDS_API_KEY=second-secret"));
    m.shutdown().await;
    drop(m);

    for entry in std::fs::read_dir(dir.path().join("data")).unwrap() {
        let file = entry.unwrap().path();
        if let Ok(bytes) = std::fs::read(&file) {
            for secret in ["first-secret", "second-secret"] {
                let found = bytes.windows(secret.len()).any(|w| w == secret.as_bytes());
                assert!(!found, "{} holds {secret}", file.display());
            }
        }
    }
}

/// A program of the test's own: the shell, or a stand-in for direnv. Another process writes it, since a
/// child that another test starts could still hold a file that this one wrote, and then it does not run.
fn program(file: &Path, text: &str) {
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let wrote = std::process::Command::new("/bin/sh")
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

/// A session in `dir/name`, which has an `.envrc`, that finds direnv in `dir/bin`.
fn with_direnv(dir: &Path, name: &str, native: &str) -> SessionCreateParams {
    let cwd = dir.join(name);
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::write(cwd.join(".envrc"), "PATH_add bin\n").unwrap();
    serde_json::from_value(serde_json::json!({
        "provider": "claude", "cwd": cwd, "resume": native,
        "env": { "PATH": format!("{}:/usr/bin:/bin", dir.join("bin").display()) },
        "policy": { "claude_shell_env": true },
    }))
    .unwrap()
}

/// direnv comes after the shell, as in a terminal. What it says is never stored, and when it is not
/// allowed any more the session hears it, once.
#[tokio::test]
async fn direnvs_variables_reach_claude_and_are_never_stored() {
    let dir = tempfile::tempdir().unwrap();
    let (shell, direnv) = (dir.path().join("shell"), dir.path().join("bin/direnv"));
    // The session's own folders hold another direnv. The shell finds the right one first.
    program(&dir.path().join("other/direnv"), "exit 1");
    program(
        &shell,
        &format!(
            "export TOOL=shells ONLY_SHELL=1 PATH=\"{}:$PATH\"\neval \"$2\"",
            dir.path().join("bin").display()
        ),
    );
    program(
        &direnv,
        r#"echo 'export TOOL=seeds-secret' >&2
printf '{"PATH":"%s/bin:%s","TOOL":"seeds-secret","DIRENV_DIFF":"seeds-secret"}' "$PWD" "$PATH""#,
    );
    let (shell, log) = (
        shell.display().to_string(),
        dir.path().join("env").display().to_string(),
    );
    let env = [
        ("SHELL", shell.as_str()),
        ("FAKE_CLAUDE_ENV_LOG", log.as_str()),
    ];
    let seen = || std::fs::read_to_string(dir.path().join("env")).unwrap();
    let m = manager(dir.path(), &env, LONG).await;
    assert!(m.capabilities().iter().any(|c| c == "claude.direnv.v1"));
    let mut p = with_direnv(dir.path(), "garden", "11111111-2222-4333-8444-0000000000f1");
    let other = dir.path().join("other").display().to_string();
    p.env
        .insert("PATH".into(), format!("{other}:/usr/bin:/bin"));
    let made = m.create_session(p).await.unwrap();
    assert!(made.missing.is_empty());
    let path = format!("\nPATH={}/bin:", dir.path().join("garden").display());
    assert!(
        format!("\n{}", seen()).contains(&path),
        "the folder's tools come first"
    );
    assert!(seen().contains("TOOL=seeds-secret") && seen().contains("ONLY_SHELL=1"));
    m.shutdown().await;
    drop(m);

    // The file changed: direnv loads nothing until the user allows it again.
    program(
        &direnv,
        "echo 'seeds-secret: .envrc is blocked' >&2; exit 1",
    );
    let refused = |b: &EventBody| matches!(b, EventBody::SessionNotice { code, .. } if code == "direnv_not_allowed");
    let m = manager(dir.path(), &env, LONG).await;
    let mut rx = events(&m, &made.session.id);
    m.start_turn(&made.session.id, Input::text("two"))
        .await
        .unwrap();
    // It stands there before anything that Claude does with the message.
    let first = until(&mut rx, |b| {
        refused(b) || format!("{b:?}").starts_with("Item")
    })
    .await;
    assert!(refused(&first.body), "{:?}", first.body);
    until(&mut rx, terminal).await;
    assert!(seen().contains("TOOL=shells") && !seen().contains("seeds-secret"));
    m.shutdown().await;
    drop(m);

    for entry in std::fs::read_dir(dir.path().join("data")).unwrap() {
        let file = entry.unwrap().path();
        if let Ok(bytes) = std::fs::read(&file) {
            let found = bytes.windows(12).any(|w| w == b"seeds-secret");
            assert!(!found, "{} holds a value", file.display());
        }
    }

    // A client that opens a session learns it from the answer.
    let m = manager(dir.path(), &env, LONG).await;
    let p = with_direnv(dir.path(), "beds", "11111111-2222-4333-8444-0000000000f2");
    let made = m.create_session(p).await.unwrap();
    assert_eq!(made.missing, ["direnv_not_allowed"]);
}

/// The folder's tools can hold another claude. The one that runs is the session's all the same.
#[tokio::test]
async fn direnvs_path_does_not_choose_the_cli() {
    let dir = tempfile::tempdir().unwrap();
    program(
        &dir.path().join("bin/direnv"),
        r#"printf '{"PATH":"%s/bin:%s"}' "$PWD" "$PATH""#,
    );
    let own = dir.path().join("bin/claude");
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_fake-claude"), &own).unwrap();
    program(
        &dir.path().join("garden/bin/claude"),
        "touch \"$HOME/the-other-one\"; exit 1",
    );
    let log = dir.path().join("env").display().to_string();
    let env = [("SHELL", "/bin/sh"), ("FAKE_CLAUDE_ENV_LOG", log.as_str())];
    let cfg = config(dir.path(), &env, LONG);
    let m = SessionManager::start(cfg, vec![Arc::new(ClaudeDriver::new())])
        .await
        .unwrap();
    let p = with_direnv(dir.path(), "garden", "11111111-2222-4333-8444-0000000000f5");
    assert!(m.create_session(p).await.unwrap().session.live);
    let seen = std::fs::read_to_string(dir.path().join("env")).unwrap();
    let first = dir.path().join("garden/bin").display().to_string();
    assert!(seen.contains(&format!("PATH={first}:")) && !dir.path().join("the-other-one").exists());
}

/// A direnv that hangs holds up its own session, and no other.
#[tokio::test]
async fn a_direnv_that_hangs_holds_up_only_its_session() {
    let dir = tempfile::tempdir().unwrap();
    program(
        &dir.path().join("bin/direnv"),
        "case \"$PWD\" in */slow) sleep 31 ;; esac\nprintf '{\"TOOL\":\"rake\"}'",
    );
    let mut cfg = config(dir.path(), &[("SHELL", "/bin/sh")], LONG);
    cfg.direnv_timeout = Duration::from_secs(3);
    let driver = Arc::new(ClaudeDriver::with_bin(env!("CARGO_BIN_EXE_fake-claude")));
    let m = SessionManager::start(cfg, vec![driver]).await.unwrap();
    let start = std::time::Instant::now();
    let timed = async |name: &str, native: &str| {
        let made = m
            .create_session(with_direnv(dir.path(), name, native))
            .await
            .unwrap();
        (made, start.elapsed())
    };
    let (slow, quick) = tokio::join!(
        timed("slow", "11111111-2222-4333-8444-0000000000f3"),
        timed("quick", "11111111-2222-4333-8444-0000000000f4"),
    );
    assert!(
        quick.0.missing.is_empty() && quick.1 < Duration::from_secs(3),
        "{:?}",
        quick.1
    );
    assert_eq!(slow.0.missing, ["direnv_timeout"]);
    assert!(
        slow.0.session.live && slow.1 >= Duration::from_secs(3) && slow.1 < Duration::from_secs(20)
    );
}

/// The shell can take seconds. Whoever opens the session meanwhile has it: nothing starts beside it.
#[tokio::test]
async fn the_shell_is_read_before_the_owner_is_looked_for() {
    use std::os::unix::fs::PermissionsExt;
    const ID: &str = "11111111-2222-4333-8444-0000000000e3";
    let dir = tempfile::tempdir().unwrap();
    let (shell, started) = (dir.path().join("shell"), dir.path().join("started"));
    let text = format!(
        "#!/bin/sh\ntouch '{}'\nsleep 1\nexport SEEDS=1\neval \"$2\"\n",
        started.display()
    );
    std::fs::write(&shell, text).unwrap();
    std::fs::set_permissions(&shell, std::fs::Permissions::from_mode(0o700)).unwrap();
    let shell = shell.display().to_string();
    let env = [("SHELL", shell.as_str())];
    let foreign = async || {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        std::fs::remove_file(&started).unwrap();
        tokio::process::Command::new("/bin/sh")
            .args(["-c", "read _; :", "claude", "--resume", ID])
            .stdin(std::process::Stdio::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let taken = |e: CoreError| e.to_string().contains("still has this session open");
    let argv = dir.path().join("argv");

    // A new session.
    let m = manager(dir.path(), &env, LONG).await;
    let mut p = params(dir.path(), ID);
    p.policy.claude_shell_env = true;
    let (refused, mut other) = tokio::join!(m.create_session(p.clone()), foreign());
    assert!(taken(refused.unwrap_err()) && !argv.exists());
    other.kill().await.unwrap();
    let s = m.create_session(p).await.unwrap().session;
    m.shutdown().await;
    drop(m);

    // One that gets its process again.
    std::fs::remove_file(&argv).unwrap();
    std::fs::remove_file(&started).unwrap();
    let m = manager(dir.path(), &env, LONG).await;
    let (refused, mut other) = tokio::join!(m.start_turn(&s.id, Input::text("one")), foreign());
    assert!(taken(refused.unwrap_err()) && !argv.exists());
    other.kill().await.unwrap();
}

/// A shell that fails is said, and Claude runs all the same.
#[tokio::test]
async fn a_shell_that_fails_is_said() {
    const NATIVE: &str = "11111111-2222-4333-8444-0000000000e2";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[("SHELL", "/usr/bin/false")], LONG).await;
    let mut p = params(dir.path(), NATIVE);
    p.policy.claude_shell_env = true;
    let s = m.create_session(p).await.unwrap().session;
    let mut rx = events(&m, &s.id);
    until(
        &mut rx,
        |b| matches!(b, EventBody::SessionNotice { code, .. } if code == "shell_env_missing"),
    )
    .await;
    m.start_turn(&s.id, Input::text("one")).await.unwrap();
    until(&mut rx, terminal).await;
}

/// The mode the session had before it moved is an explicit setting: it reaches the CLI unchanged, auriga
/// asks nothing of its own and answers nothing, and a restarted daemon still knows it.
#[tokio::test]
async fn claudes_own_permission_mode_is_kept_across_a_restart() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000002";
    for (mode, name) in [
        (ClaudePermissionMode::BypassPermissions, "bypassPermissions"),
        (ClaudePermissionMode::Default, "default"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut p = params(dir.path(), NATIVE);
        p.policy.mode = PolicyMode::Full;
        p.policy.claude_permission_mode = Some(mode);
        let m = manager(dir.path(), &[], LONG).await;
        assert!(
            m.capabilities()
                .iter()
                .any(|c| c == "claude.permission_mode.v1")
        );
        let s = m.create_session(p).await.unwrap().session;
        // What the CLI asks although the mode decides is for a person, also in the full mode.
        let mut rx = events(&m, &s.id);
        m.start_turn(&s.id, Input::text("approve")).await.unwrap();
        until(&mut rx, |b| {
            matches!(
                b,
                EventBody::SessionState {
                    state: SessionState::NeedsYou,
                    ..
                }
            )
        })
        .await;
        m.shutdown().await;
        drop(m);

        std::fs::remove_file(dir.path().join("argv")).unwrap();
        let m = manager(dir.path(), &[], LONG).await;
        let mut rx = events(&m, &s.id);
        m.start_turn(&s.id, Input::text("two")).await.unwrap();
        until(&mut rx, terminal).await;
        until(&mut rx, terminal).await;
        let argv = std::fs::read_to_string(dir.path().join("argv")).unwrap();
        assert!(
            argv.contains(&format!("--permission-mode\n{name}\n")),
            "{argv}"
        );
        assert!(!argv.contains("--settings"), "{argv}");
        m.shutdown().await;
    }
}

/// The process of a daemon that died can outlive it. Nothing else starts on the session until it is gone.
#[tokio::test]
async fn another_process_on_the_session_is_never_joined() {
    const ID: &str = "11111111-2222-4333-8444-0000000000aa";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[], LONG).await;
    let s = m
        .create_session(params(dir.path(), ID))
        .await
        .unwrap()
        .session;
    m.shutdown().await;
    drop(m);
    std::fs::remove_file(dir.path().join("argv")).unwrap();
    let mut other = tokio::process::Command::new("/bin/sh")
        .args(["-c", "read _; :", "claude", "--resume", ID])
        .stdin(std::process::Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let m = manager(dir.path(), &[], LONG).await;
    let mut rx = events(&m, &s.id);
    let refused = m.start_turn(&s.id, Input::text("one")).await.unwrap_err();
    assert!(
        refused.to_string().contains("still has this session open"),
        "{refused}"
    );
    // The caller still has its message: nothing here says it was taken.
    let info = m.get_session(&s.id).unwrap().session;
    assert!(info.turns == 0 && !info.live && info.state != SessionState::Working);
    assert!(m.create_session(params(dir.path(), ID)).await.is_err());
    // Nothing was started, not even for a moment.
    assert!(!dir.path().join("argv").exists());

    other.kill().await.unwrap();
    m.start_turn(&s.id, Input::text("two")).await.unwrap();
    let done = until(&mut rx, terminal).await;
    assert!(
        matches!(&done.body, EventBody::TurnTerminal { failure: None, .. }),
        "{done:?}"
    );
}

#[tokio::test]
async fn a_lost_session_is_an_error_and_never_a_fresh_one() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000003";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[], LONG).await;
    let s = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    m.shutdown().await;
    drop(m);
    let m = manager(dir.path(), &[("FAKE_CLAUDE_LOSE_RESUME", "1")], LONG).await;
    let refused = m.start_turn(&s.id, Input::text("hello")).await.unwrap_err();
    assert!(
        matches!(&refused, CoreError::Failure(f) if f.class == FailureClass::ResumeLost),
        "{refused}"
    );
    let info = m.get_session(&s.id).unwrap().session;
    assert!(!info.live && info.turns == 0 && info.native_id.as_deref() == Some(NATIVE));
    // Never reached claude, and a create that cannot resume leaves nothing behind.
    assert!(
        !dir.path().join("stdin").exists() || {
            let log = std::fs::read_to_string(dir.path().join("stdin")).unwrap();
            !log.contains("hello")
        }
    );
    let other = "99999999-2222-4333-8444-555555555555";
    assert!(
        m.create_session(params(dir.path(), other))
            .await
            .unwrap_err()
            .to_string()
            .contains("No conversation found")
    );
    assert_eq!(
        m.list_sessions(&Default::default()).unwrap().sessions.len(),
        1
    );
}

#[tokio::test]
async fn another_native_id_stops_the_cli() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000004";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[("FAKE_CLAUDE_OTHER_ID", "1")], LONG).await;
    let s = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("hello")).await.unwrap();
    let end = until(&mut rx, terminal).await;
    assert!(matches!(
        end.body,
        EventBody::TurnTerminal { status: TurnStatus::Failed, failure: Some(f), .. }
            if f.class == FailureClass::ResumeLost
    ));
    let info = m.get_session(&s.id).unwrap().session;
    assert!(!info.live && info.native_id.as_deref() == Some(NATIVE));
}

#[tokio::test]
async fn background_work_keeps_the_process_and_its_own_turn_is_recorded() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000005";
    let dir = tempfile::tempdir().unwrap();
    // Far shorter than the 400 ms the task takes.
    let m = manager(dir.path(), &[], Duration::from_millis(60)).await;
    let s = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("background"))
        .await
        .unwrap();
    until(&mut rx, terminal).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let info = m.get_session(&s.id).unwrap().session;
    assert!(info.live && info.background_tasks == 1);
    assert!(m.close_session(&s.id).await.is_err());
    let began = until(&mut rx, |b| matches!(b, EventBody::TurnStarted { .. })).await;
    assert!(matches!(&began.body, EventBody::TurnStarted { input } if input.text.is_empty()));
    let end = until(&mut rx, terminal).await;
    assert_eq!(end.turn, began.turn);
    // Idling never stops a continued session: the CLI may have scheduled work for later.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let info = m.get_session(&s.id).unwrap().session;
    assert!(info.live && info.background_tasks == 0);
    m.close_session(&s.id).await.unwrap();
}

#[tokio::test]
async fn refuses_ids_that_could_read_as_flags() {
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[], LONG).await;
    for id in ["", "--help", "a b", "x\ny"] {
        assert!(matches!(
            m.create_session(params(dir.path(), id)).await,
            Err(CoreError::InvalidParams(_))
        ));
    }
}

fn change(id: &SessionId, field: &str, value: &str) -> SessionConfigureParams {
    let mut p = serde_json::json!({ "session": id });
    p[field] = value.into();
    serde_json::from_value(p).unwrap()
}

/// What a change leaves behind: the values in the store and the arguments of the next start.
#[tokio::test]
async fn settings_change_in_a_turn_and_survive_a_restart() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000011";
    let dir = tempfile::tempdir().unwrap();
    let mut p = params(dir.path(), NATIVE);
    p.policy.claude_permission_mode = Some(ClaudePermissionMode::Plan);
    let m = manager(dir.path(), &[], LONG).await;
    assert!(
        m.capabilities()
            .iter()
            .any(|c| c == "claude.live_settings.v1")
    );
    let s = m.create_session(p).await.unwrap().session;
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("slow")).await.unwrap();
    until(&mut rx, |b| matches!(b, EventBody::ItemDelta { .. })).await;
    m.configure_session(change(&s.id, "model", "claude-haiku-5-5"))
        .await
        .unwrap();
    m.configure_session(change(&s.id, "effort", "high"))
        .await
        .unwrap();
    let info = m
        .configure_session(change(&s.id, "claude_permission_mode", "acceptEdits"))
        .await
        .unwrap();
    // The turn went on.
    assert!(info.state == SessionState::Working && info.live);
    assert_eq!(info.model.as_deref(), Some("claude-haiku-5-5"));
    until(&mut rx, |b| {
        matches!(b, EventBody::SessionSettings { model: Some(m), effort: Some(e), claude_permission_mode: Some(ClaudePermissionMode::AcceptEdits) }
            if m == "claude-haiku-5-5" && e == "high")
    })
    .await;
    m.interrupt(&s.id).await.unwrap();
    until(&mut rx, terminal).await;

    // What claude refuses, or could never take, changes nothing.
    for (field, value) in [
        ("model", "no-such-model"),
        ("model", "--resume"),
        ("effort", "huge"),
        ("claude_permission_mode", "bypassPermissions"),
    ] {
        assert!(
            m.configure_session(change(&s.id, field, value))
                .await
                .is_err(),
            "{value}"
        );
    }
    let mut two = change(&s.id, "model", "a");
    two.effort = Some("low".into());
    assert!(m.configure_session(two).await.is_err());
    m.shutdown().await;
    drop(m);

    // Stored without a process, too.
    let m = manager(dir.path(), &[], LONG).await;
    m.configure_session(change(&s.id, "effort", "max"))
        .await
        .unwrap();
    let refused = change(&s.id, "claude_permission_mode", "bypassPermissions");
    assert!(m.configure_session(refused).await.is_err());
    let cursor = m.cursor();
    let filter = EventFilter {
        sessions: vec![s.id.clone()],
        types: vec![],
    };
    let mut rx = m.subscribe(filter, Some(cursor)).unwrap().1;
    m.start_turn(&s.id, Input::text("two")).await.unwrap();
    until(&mut rx, terminal).await;
    let argv = std::fs::read_to_string(dir.path().join("argv")).unwrap();
    for want in [
        "--permission-mode\nacceptEdits\n",
        "--model\nclaude-haiku-5-5\n",
        "--effort\nmax\n",
    ] {
        assert!(argv.contains(want), "{argv}");
    }
    assert!(!argv.contains("dangerously"), "{argv}");
    m.close_session(&s.id).await.unwrap();
    assert!(
        m.configure_session(change(&s.id, "effort", "low"))
            .await
            .is_err()
    );
}

/// A confirmation that comes after the caller gave up is stored all the same, and nothing waits
/// behind it: the interrupt gets through.
#[tokio::test]
async fn a_late_confirmation_is_stored_and_holds_nothing_up() {
    let dir = tempfile::tempdir().unwrap();
    // A fresh session: its first `init` names another model, before the change.
    let mut p = params(dir.path(), "");
    p.resume = None;
    let m = manager(dir.path(), &[("FAKE_CLAUDE_SETTING", "late")], LONG).await;
    let s = m.create_session(p).await.unwrap().session;
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("slow")).await.unwrap();
    until(&mut rx, |b| matches!(b, EventBody::ItemDelta { .. })).await;
    let model = m.configure_session(change(&s.id, "model", "claude-haiku-5-5"));
    let Err(CoreError::Failure(f)) = model.await else {
        panic!("not confirmed yet")
    };
    assert_eq!(f.class, FailureClass::Timeout);
    let stored = m.get_session(&s.id).unwrap().session.model;
    assert_eq!(stored.as_deref(), Some("fake-model"));
    let waiting = {
        let (m, p) = (m.clone(), change(&s.id, "effort", "high"));
        tokio::spawn(async move { m.configure_session(p).await })
    };
    let stdin = || std::fs::read_to_string(dir.path().join("stdin")).unwrap();
    while !stdin().contains("effortLevel") {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::timeout(Duration::from_secs(5), m.interrupt(&s.id))
        .await
        .unwrap()
        .unwrap();
    until(&mut rx, terminal).await;
    // In time or not: it is stored.
    let _ = waiting.await.unwrap();
    let now = m.get_session(&s.id).unwrap().session;
    assert_eq!(now.model.as_deref(), Some("claude-haiku-5-5"));
    assert_eq!(now.effort.as_deref(), Some("high"));
}

/// Claude says which mode is in effect. That one is stored, not the one that was asked for.
#[tokio::test]
async fn the_mode_claude_confirms_is_the_stored_one() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000015";
    let dir = tempfile::tempdir().unwrap();
    let mut p = params(dir.path(), NATIVE);
    p.policy.claude_permission_mode = Some(ClaudePermissionMode::Plan);
    let m = manager(dir.path(), &[("FAKE_CLAUDE_SETTING", "other")], LONG).await;
    let s = m.create_session(p).await.unwrap().session;
    let info = m
        .configure_session(change(&s.id, "claude_permission_mode", "auto"))
        .await
        .unwrap();
    assert_eq!(
        info.policy.claude_permission_mode,
        Some(ClaudePermissionMode::Default)
    );
}

/// The process ends before it confirms: the caller hears it, and the old value stays.
#[tokio::test]
async fn a_change_without_a_process_to_confirm_it_is_not_stored() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000016";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[("FAKE_CLAUDE_SETTING", "late")], LONG).await;
    let s = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    let (change, ended) = tokio::join!(
        m.configure_session(change(&s.id, "effort", "high")),
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            m.close_session(&s.id).await
        }
    );
    ended.unwrap();
    assert!(change.is_err());
    assert_eq!(m.get_session(&s.id).unwrap().session.effort, None);
}

/// Only a session that had `bypassPermissions` can go back to it, also after a restart.
#[tokio::test]
async fn bypass_can_be_left_and_taken_again_only_where_it_was() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000012";
    let dir = tempfile::tempdir().unwrap();
    let mut p = params(dir.path(), NATIVE);
    p.policy.claude_permission_mode = Some(ClaudePermissionMode::BypassPermissions);
    let m = manager(dir.path(), &[], LONG).await;
    let s = m.create_session(p).await.unwrap().session;
    let to = |mode: &str| change(&s.id, "claude_permission_mode", mode);
    m.configure_session(to("default")).await.unwrap();
    m.shutdown().await;
    drop(m);
    let m = manager(dir.path(), &[], LONG).await;
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("one")).await.unwrap();
    until(&mut rx, terminal).await;
    let argv = std::fs::read_to_string(dir.path().join("argv")).unwrap();
    assert!(
        argv.contains("--permission-mode\ndefault\n--allow-dangerously-skip-permissions"),
        "{argv}"
    );
    let info = m.configure_session(to("bypassPermissions")).await.unwrap();
    assert_eq!(
        info.policy.claude_permission_mode,
        Some(ClaudePermissionMode::BypassPermissions)
    );
}

/// "Allow for this session" can carry a mode of Claude's own choice. The stored mode follows it.
#[tokio::test]
async fn a_mode_that_an_answer_changed_is_the_stored_one() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000013";
    let dir = tempfile::tempdir().unwrap();
    let mut p = params(dir.path(), NATIVE);
    p.policy.claude_permission_mode = Some(ClaudePermissionMode::Default);
    let m = manager(dir.path(), &[], LONG).await;
    let s = m.create_session(p).await.unwrap().session;
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("approve")).await.unwrap();
    until(&mut rx, |b| {
        matches!(
            b,
            EventBody::SessionState {
                state: SessionState::NeedsYou,
                ..
            }
        )
    })
    .await;
    let asked = m.get_session(&s.id).unwrap().pending[0].clone();
    let Ask::Approval(approval) = &asked.ask else {
        panic!("not an approval")
    };
    // What "for the session" would do is said before anybody answers.
    assert_eq!(approval.session_updates[0]["type"], "setMode");
    assert_eq!(approval.session_updates[0]["destination"], "session");
    let request = asked.request_id;
    let open = m.get_request(&request).unwrap();
    assert_eq!(open.request.state, RequestState::Pending);
    assert_eq!((open.session, open.answered_at), (s.id.clone(), None));
    m.respond(
        &request,
        Decision::AllowForSession { rule: None },
        Some("phone".into()),
    )
    .await
    .unwrap();
    until(&mut rx, terminal).await;
    let sent = std::fs::read_to_string(dir.path().join("stdin")).unwrap();
    let sent = sent
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find_map(|v| v.pointer("/response/response/updatedPermissions").cloned());
    assert_eq!(sent, Some(serde_json::json!(approval.session_updates)));
    let done = m.get_request(&request).unwrap();
    assert_eq!(done.request.state, RequestState::Answered);
    assert_eq!(
        done.request.decision,
        Some(Decision::AllowForSession { rule: None })
    );
    assert_eq!(done.request.answered_by.as_deref(), Some("phone"));
    assert!(done.answered_at.is_some());
    assert!(m.get_request(&"req_none".into()).is_err());
    assert!(m.capabilities().iter().any(|c| c == "request.get.v1"));
    let policy = m.get_session(&s.id).unwrap().session.policy;
    assert_eq!(
        policy.claude_permission_mode,
        Some(ClaudePermissionMode::AcceptEdits)
    );
    // Auriga's own policy is not Claude's to change.
    let mut p = params(dir.path(), "11111111-2222-4333-8444-000000000014");
    p.policy.mode = PolicyMode::AutoEdits;
    let own = m.create_session(p).await.unwrap().session;
    assert!(
        m.configure_session(change(&own.id, "claude_permission_mode", "default"))
            .await
            .is_err()
    );
}

fn labels(name: &str) -> std::collections::BTreeMap<String, String> {
    [("thread".to_string(), name.to_string())].into()
}

fn alive(pid: &str) -> bool {
    std::process::Command::new("/bin/kill")
        .args(["-0", pid])
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap()
        .success()
}

/// The pids that left a note.
fn noted(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir.join(".claude/sessions"))
        .unwrap()
        .map(|e| {
            e.unwrap()
                .path()
                .file_stem()
                .unwrap()
                .to_string_lossy()
                .into_owned()
        })
        .collect()
}

/// The same process goes on in a new session, and the old conversation can be opened beside it.
#[tokio::test]
async fn a_clear_hands_the_process_to_a_new_session() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000011";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[("FAKE_CLAUDE_NOTE", "1")], LONG).await;
    assert!(m.capabilities().iter().any(|c| c == "claude.clear.v1"));
    let mut p = params(dir.path(), NATIVE);
    p.model = Some("m1".into());
    p.effort = Some("low".into());
    p.policy.claude_permission_mode = Some(ClaudePermissionMode::BypassPermissions);
    p.labels = labels("old");
    let old = m.create_session(p).await.unwrap().session;
    let mut was = events(&m, &old.id);
    m.start_turn(&old.id, Input::text("one")).await.unwrap();
    until(&mut was, terminal).await;

    let new = m.clear_session(&old.id, labels("new")).await.unwrap();
    assert!(new.id != old.id && new.continued && new.live && new.turns == 0);
    let native = new.native_id.clone().unwrap();
    assert!(native.starts_with("cleared-"), "{native}");
    assert_eq!(new.labels, labels("new"));
    assert_eq!(
        (&new.model, &new.effort, &new.policy, &new.cwd),
        (&old.model, &old.effort, &old.policy, &old.cwd)
    );
    let ended = m.get_session(&old.id).unwrap().session;
    assert!(ended.state == SessionState::Ended && !ended.live && ended.turns == 1);
    assert_eq!(ended.native_id.as_deref(), Some(NATIVE));
    assert_eq!(m.live_count(), 1);
    // The clear itself is no turn, in neither of them.
    m.start_turn(&new.id, Input::text("two")).await.unwrap();
    let mut rx = events(&m, &new.id);
    let created = rx.recv().await.unwrap();
    assert!(matches!(created.body, EventBody::SessionCreated { .. }));
    until(
        &mut rx,
        |b| matches!(b, EventBody::TurnStarted { input } if input.text == "two"),
    )
    .await;
    let done = until(&mut rx, terminal).await;
    assert!(matches!(
        &done.body,
        EventBody::TurnTerminal { failure: None, .. }
    ));
    assert_eq!(m.get_session(&new.id).unwrap().session.turns, 1);
    assert!(m.start_turn(&old.id, Input::text("late")).await.is_err());
    assert_eq!(noted(dir.path()).len(), 1);

    // Its arguments still name the old session, but it has left that one.
    let again = m.create_session(params(dir.path(), NATIVE)).await.unwrap();
    assert_eq!(again.session.native_id.as_deref(), Some(NATIVE));
    assert_eq!(m.live_count(), 2);
    // And nothing else may open the new one, whose id is in no arguments.
    let taken = m.create_session(params(dir.path(), &native)).await;
    assert!(matches!(taken, Err(CoreError::InvalidState(_))));
    let other = tempfile::tempdir().unwrap();
    let m2 = manager(
        other.path(),
        &[(
            "CLAUDE_CONFIG_DIR",
            &dir.path().join(".claude").display().to_string(),
        )],
        LONG,
    )
    .await;
    let refused = m2.create_session(params(other.path(), &native)).await;
    assert!(
        refused
            .unwrap_err()
            .to_string()
            .contains("still has this session open")
    );

    // After a restart the new session resumes itself.
    m.shutdown().await;
    drop(m);
    let m = manager(dir.path(), &[], LONG).await;
    let mut rx = events(&m, &new.id);
    m.start_turn(&new.id, Input::text("three")).await.unwrap();
    until(&mut rx, terminal).await;
    until(&mut rx, terminal).await;
    let argv = std::fs::read_to_string(dir.path().join("argv")).unwrap();
    assert!(argv.contains(&format!("--resume\n{native}")), "{argv}");
    assert!(
        argv.contains("--permission-mode\nbypassPermissions\n"),
        "{argv}"
    );
}

/// Background work moves with its process, and the turn it causes goes to the new conversation.
#[tokio::test]
async fn background_work_moves_with_a_clear() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000012";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[], Duration::from_millis(60)).await;
    let old = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    let mut rx = events(&m, &old.id);
    m.start_turn(&old.id, Input::text("background"))
        .await
        .unwrap();
    until(&mut rx, terminal).await;
    let new = m.clear_session(&old.id, labels("new")).await.unwrap();
    assert!(new.live && new.background_tasks == 1);
    let ended = m.get_session(&old.id).unwrap().session;
    assert!(!ended.live && ended.background_tasks == 0 && ended.turns == 1);
    let mut rx = events(&m, &new.id);
    let began = until(&mut rx, |b| matches!(b, EventBody::TurnStarted { .. })).await;
    assert_eq!(until(&mut rx, terminal).await.turn, began.turn);
    let info = m.get_session(&new.id).unwrap().session;
    assert!(info.live && info.background_tasks == 0 && info.turns == 1);
    assert_eq!(m.get_session(&old.id).unwrap().session.turns, 1);
}

#[tokio::test]
async fn a_clear_waits_for_nobody_and_takes_no_message() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000013";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[("FAKE_CLAUDE_CLEAR", "300")], LONG).await;
    let s = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    let mut rx = events(&m, &s.id);
    for busy in ["slow", "approve"] {
        m.start_turn(&s.id, Input::text(busy)).await.unwrap();
        if busy == "approve" {
            until(&mut rx, |b| {
                matches!(
                    b,
                    EventBody::SessionState {
                        state: SessionState::NeedsYou,
                        ..
                    }
                )
            })
            .await;
        }
        let refused = m.clear_session(&s.id, labels("new")).await;
        assert!(matches!(refused, Err(CoreError::InvalidState(_))), "{busy}");
        m.interrupt(&s.id).await.unwrap();
        until(&mut rx, terminal).await;
    }
    let turns = m.get_session(&s.id).unwrap().session.turns;
    // A message sent during the clear reaches neither conversation: the caller still has it.
    let clearing = {
        let (m, id) = (m.clone(), s.id.clone());
        tokio::spawn(async move { m.clear_session(&id, labels("new")).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(m.start_turn(&s.id, Input::text("meanwhile")).await.is_err());
    let new = clearing.await.unwrap().unwrap();
    assert_eq!(m.get_session(&s.id).unwrap().session.turns, turns);
    assert_eq!(m.get_session(&new.id).unwrap().session.turns, 0);
    let log = std::fs::read_to_string(dir.path().join("stdin")).unwrap();
    assert!(!log.contains("meanwhile"));
    // Only once.
    assert!(m.clear_session(&s.id, labels("again")).await.is_err());
}

/// Whatever goes wrong, there is one session on the old conversation, and it goes on.
#[tokio::test]
async fn a_failed_clear_leaves_the_old_conversation() {
    // Late: the answer comes after the timeout, while the process is being stopped.
    for (how, live) in [
        ("keep", true),
        ("exit", false),
        ("ask", false),
        ("2500", false),
    ] {
        const NATIVE: &str = "11111111-2222-4333-8444-000000000014";
        let dir = tempfile::tempdir().unwrap();
        let env = [("FAKE_CLAUDE_CLEAR", how), ("FAKE_CLAUDE_NOTE", "1")];
        let m = manager(dir.path(), &env, LONG).await;
        let s = m
            .create_session(params(dir.path(), NATIVE))
            .await
            .unwrap()
            .session;
        let refused = m.clear_session(&s.id, labels("new")).await.unwrap_err();
        // Answered only once the process is gone, or known to be where it was.
        let pids = noted(dir.path());
        assert!(
            pids.len() == 1 && alive(&pids[0]) == live,
            "{how}: {refused}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        let all = m.list_sessions(&Default::default()).unwrap().sessions;
        assert_eq!(all.len(), 1, "{how}");
        assert!(
            all[0].live == live && all[0].state != SessionState::Ended,
            "{how}"
        );
        assert_eq!(all[0].native_id.as_deref(), Some(NATIVE));
        // Nothing of it stays behind: no turn, no request that nobody can answer.
        assert!(all[0].turns == 0 && all[0].pending_requests == 0, "{how}");
        assert_ne!(all[0].state, SessionState::NeedsYou, "{how}");
        let mut rx = events(&m, &s.id);
        m.start_turn(&s.id, Input::text("two")).await.unwrap();
        let done = until(&mut rx, terminal).await;
        assert!(
            matches!(&done.body, EventBody::TurnTerminal { failure: None, .. }),
            "{how}: {done:?}"
        );
        m.shutdown().await;
    }
}

fn notices(m: &SessionManager, id: &SessionId) -> Vec<(String, String)> {
    let all = EventsReadParams {
        session: id.clone(),
        after_seq: 0,
        limit: Some(5000),
    };
    let events = m.read_events(&all).unwrap().events;
    let said = events.into_iter().filter_map(|e| match e.body {
        EventBody::SessionNotice { code, message, .. } => Some((code, message)),
        _ => None,
    });
    said.collect()
}

/// The modes claude was asked for, and the messages it got, in order.
fn told(dir: &Path) -> Vec<String> {
    std::fs::read_to_string(dir.join("stdin"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .filter_map(|v| {
            v.pointer("/request/mode")
                .or(v.pointer("/message/content/0/text"))
                .and_then(|t| t.as_str().map(str::to_owned))
        })
        .collect()
}

async fn in_mode(
    m: &SessionManager,
    dir: &Path,
    native: &str,
    start: ClaudePermissionMode,
) -> SessionInfo {
    let mut p = params(dir, native);
    p.policy.claude_permission_mode = Some(start);
    m.create_session(p).await.unwrap().session
}

/// A new conversation never allows more than the one before it, whatever claude says it is in.
#[tokio::test]
async fn a_clear_never_brings_a_freer_mode() {
    use ClaudePermissionMode::*;
    const NATIVE: &str = "11111111-2222-4333-8444-000000000021";
    for (how, start, had_bypass) in [
        (":bypassPermissions", Default, false),
        (":bypassPermissions", Default, true),
        ("status:bypassPermissions", Default, false),
        ("after:bypassPermissions", Default, false),
        ("after:auto", Default, false),
        (":auto", Default, false),
        (":acceptEdits", Plan, false),
        ("status:auto", AcceptEdits, true),
    ] {
        let case = format!("{how} from {start:?}, bypass {had_bypass}");
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path(), &[("FAKE_CLAUDE_CLEAR", how)], LONG).await;
        let first = if had_bypass { BypassPermissions } else { start };
        let old = in_mode(&m, dir.path(), NATIVE, first).await;
        if had_bypass {
            m.configure_session(change(&old.id, "claude_permission_mode", start.as_str()))
                .await
                .unwrap();
        }
        let before = told(dir.path()).len();
        let new = m.clear_session(&old.id, labels("new")).await.unwrap();
        let mode = |id: &SessionId| {
            let info = m.get_session(id).unwrap().session;
            info.policy.claude_permission_mode.unwrap()
        };
        assert!(new.live, "{case}");
        assert_eq!(new.policy.claude_permission_mode, Some(start), "{case}");
        assert_eq!(mode(&old.id), start, "{case}");
        // Claude has answered: nothing it does from here on is in the other mode.
        let mut rx = events(&m, &new.id);
        m.start_turn(&new.id, Input::text("two")).await.unwrap();
        until(&mut rx, terminal).await;
        assert_eq!(
            told(dir.path())[before..],
            ["/clear", start.as_str(), "two"],
            "{case}"
        );
        assert_eq!(mode(&new.id), start, "{case}");
        let said = notices(&m, &new.id);
        assert!(
            said.len() == 1
                && said[0].0 == "mode_set_back"
                && said[0].1.contains(&format!("back in `{}`", start.as_str())),
            "{case}: {said:?}"
        );
        // What somebody chooses later counts.
        m.configure_session(change(&new.id, "claude_permission_mode", "auto"))
            .await
            .unwrap();
        m.start_turn(&new.id, Input::text("three")).await.unwrap();
        until(&mut rx, terminal).await;
        assert_eq!(mode(&new.id), Auto, "{case}");
        m.shutdown().await;
    }
}

/// A stricter mode is taken as claude reports it, and the same one needs no word.
#[tokio::test]
async fn a_clear_follows_a_stricter_mode() {
    use ClaudePermissionMode::*;
    const NATIVE: &str = "11111111-2222-4333-8444-000000000022";
    for (how, now) in [
        (":default", Default),
        ("status:default", Default),
        ("after:default", Default),
        ("0", AcceptEdits),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path(), &[("FAKE_CLAUDE_CLEAR", how)], LONG).await;
        let old = in_mode(&m, dir.path(), NATIVE, AcceptEdits).await;
        let new = m.clear_session(&old.id, labels("new")).await.unwrap();
        assert_eq!(new.policy.claude_permission_mode, Some(now), "{how}");
        // The ended one keeps its own, for the day it is opened again.
        let ended = m.get_session(&old.id).unwrap().session;
        assert_eq!(
            ended.policy.claude_permission_mode,
            Some(AcceptEdits),
            "{how}"
        );
        assert_eq!(told(dir.path()), ["/clear"], "{how}");
        assert!(notices(&m, &new.id).is_empty(), "{how}");
        m.shutdown().await;
    }
}

/// Claude stays in the freer mode: its process ends, and the next one starts in the right mode.
#[tokio::test]
async fn a_claude_that_does_not_go_back_is_stopped() {
    use ClaudePermissionMode::*;
    const NATIVE: &str = "11111111-2222-4333-8444-000000000023";
    // It refuses, names another mode, or says nothing.
    for (setting, start, work) in [
        ("refuse", Default, false),
        ("refuse", Default, true),
        ("other", DontAsk, false),
        ("late", Default, false),
    ] {
        let case = format!("{setting}, work {work}");
        let dir = tempfile::tempdir().unwrap();
        let env = [
            ("FAKE_CLAUDE_CLEAR", ":bypassPermissions"),
            ("FAKE_CLAUDE_SETTING", setting),
            ("FAKE_CLAUDE_NOTE", "1"),
        ];
        let m = manager(dir.path(), &env, LONG).await;
        let old = in_mode(&m, dir.path(), NATIVE, start).await;
        if work {
            let mut rx = events(&m, &old.id);
            m.start_turn(&old.id, Input::text("background"))
                .await
                .unwrap();
            until(&mut rx, terminal).await;
        }
        let new = m.clear_session(&old.id, labels("new")).await.unwrap();
        assert!(!new.live && new.background_tasks == 0, "{case}");
        assert_eq!(new.policy.claude_permission_mode, Some(start), "{case}");
        let pids = noted(dir.path());
        assert!(pids.len() == 1 && !alive(&pids[0]), "{case}");
        let mut rx = events(&m, &new.id);
        m.start_turn(&new.id, Input::text("two")).await.unwrap();
        let done = until(&mut rx, terminal).await;
        assert!(
            matches!(&done.body, EventBody::TurnTerminal { failure: None, .. }),
            "{case}: {done:?}"
        );
        let argv = std::fs::read_to_string(dir.path().join("argv")).unwrap();
        let native = new.native_id.unwrap();
        for part in [
            format!("--permission-mode\n{}", start.as_str()),
            format!("--resume\n{native}"),
        ] {
            assert!(argv.contains(&part), "{case}: {argv}");
        }
        let now = m.get_session(&new.id).unwrap().session;
        assert_eq!(now.policy.claude_permission_mode, Some(start), "{case}");
        let said = notices(&m, &new.id);
        assert!(
            said.len() == 1
                && said[0].0 == "mode_not_set"
                && said[0].1.contains("background work") == work,
            "{case}: {said:?}"
        );
        m.shutdown().await;
    }
}

/// The first turn of the new conversation begins in another mode than claude had said.
#[tokio::test]
async fn the_first_turn_after_a_clear_is_held_to_the_mode_too() {
    use ClaudePermissionMode::*;
    const NATIVE: &str = "11111111-2222-4333-8444-000000000024";
    for (how, code, live) in [
        ("turn:acceptEdits", "mode_set_back", true),
        // It went back and left again: it is not asked a second time.
        ("again:acceptEdits", "mode_not_set", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let m = manager(dir.path(), &[("FAKE_CLAUDE_CLEAR", how)], LONG).await;
        let old = in_mode(&m, dir.path(), NATIVE, Default).await;
        let new = m.clear_session(&old.id, labels("new")).await.unwrap();
        let mut rx = events(&m, &new.id);
        m.start_turn(&new.id, Input::text("slow")).await.unwrap();
        until(
            &mut rx,
            |b| matches!(b, EventBody::SessionNotice { code: c, .. } if c == code),
        )
        .await;
        let now = m.get_session(&new.id).unwrap().session;
        assert_eq!(now.policy.claude_permission_mode, Some(Default), "{how}");
        assert_eq!(now.live, live, "{how}");
        let want: &[&str] = if live {
            &["/clear", "slow", "default"]
        } else {
            &["/clear", "default", "slow"]
        };
        assert_eq!(told(dir.path()), want, "{how}");
        m.shutdown().await;
    }
}

/// Claude stays in its conversation, but in a freer mode.
#[tokio::test]
async fn a_failed_clear_brings_no_freer_mode_either() {
    use ClaudePermissionMode::*;
    const NATIVE: &str = "11111111-2222-4333-8444-000000000025";
    let dir = tempfile::tempdir().unwrap();
    let env = [("FAKE_CLAUDE_CLEAR", "keep:acceptEdits")];
    let m = manager(dir.path(), &env, LONG).await;
    let s = in_mode(&m, dir.path(), NATIVE, Default).await;
    assert!(m.clear_session(&s.id, labels("new")).await.is_err());
    let mut rx = events(&m, &s.id);
    m.start_turn(&s.id, Input::text("two")).await.unwrap();
    until(&mut rx, terminal).await;
    assert_eq!(told(dir.path()), ["/clear", "default", "two"]);
    let now = m.get_session(&s.id).unwrap().session;
    assert_eq!(now.policy.claude_permission_mode, Some(Default));
    let mut rx = events(&m, &s.id);
    until(
        &mut rx,
        |b| matches!(b, EventBody::SessionNotice { code, .. } if code == "mode_set_back"),
    )
    .await;
}

/// Nobody ever chose bypass for the session: claude is brought back from it, not only not believed.
#[tokio::test]
async fn an_unexpected_bypass_is_taken_back() {
    use ClaudePermissionMode::*;
    const NATIVE: &str = "11111111-2222-4333-8444-000000000026";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[], LONG).await;
    let s = in_mode(&m, dir.path(), NATIVE, Default).await;
    let mut rx = events(&m, &s.id);
    let mode = || {
        let info = m.get_session(&s.id).unwrap().session;
        info.policy.claude_permission_mode
    };
    m.start_turn(&s.id, Input::text("mode bypassPermissions"))
        .await
        .unwrap();
    until(
        &mut rx,
        |b| matches!(b, EventBody::SessionNotice { code, .. } if code == "mode_set_back"),
    )
    .await;
    assert_eq!(mode(), Some(Default));
    // Another mode that follows from a turn is Claude's to report.
    m.start_turn(&s.id, Input::text("mode acceptEdits"))
        .await
        .unwrap();
    until(&mut rx, |b| matches!(b, EventBody::SessionSettings { .. })).await;
    assert_eq!(mode(), Some(AcceptEdits));
}

/// A daemon that dies after `/clear` was written and before the new session is stored.
#[tokio::test]
async fn a_daemon_that_dies_during_a_clear_keeps_the_old_session() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000015";
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path(), &[("FAKE_CLAUDE_CLEAR", "600")], LONG);
    // Its own runtime: dropping it ends every task at once.
    let (tx, rx) = std::sync::mpsc::channel();
    let cwd = dir.path().to_owned();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let driver = Arc::new(ClaudeDriver::with_bin(env!("CARGO_BIN_EXE_fake-claude")));
            let m = SessionManager::start(cfg, vec![driver]).await.unwrap();
            let s = m
                .create_session(params(&cwd, NATIVE))
                .await
                .unwrap()
                .session;
            let id = s.id.clone();
            tokio::spawn(async move { m.clear_session(&id, labels("new")).await });
            tokio::time::sleep(Duration::from_millis(200)).await;
            tx.send(s.id).unwrap();
        });
        rt.shutdown_background();
    })
    .join()
    .unwrap();
    let id = rx.recv().unwrap();
    let log = std::fs::read_to_string(dir.path().join("stdin")).unwrap();
    assert!(log.contains("/clear"));

    let m = manager(dir.path(), &[], LONG).await;
    let all = m.list_sessions(&Default::default()).unwrap().sessions;
    assert!(all.len() == 1 && all[0].id == id && all[0].state != SessionState::Ended);
    let mut rx = events(&m, &id);
    m.start_turn(&id, Input::text("two")).await.unwrap();
    let done = until(&mut rx, terminal).await;
    assert!(
        matches!(&done.body, EventBody::TurnTerminal { failure: None, .. }),
        "{done:?}"
    );
    assert_eq!(
        m.get_session(&id).unwrap().session.native_id.as_deref(),
        Some(NATIVE)
    );
}

/// A turn claude began just before it read the clear belongs to the old conversation, whole.
#[tokio::test]
async fn a_turn_of_its_own_before_the_clear_stays_in_the_old_session() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000016";
    let dir = tempfile::tempdir().unwrap();
    let m = manager(dir.path(), &[("FAKE_CLAUDE_CLEAR", "own")], LONG).await;
    let old = m
        .create_session(params(dir.path(), NATIVE))
        .await
        .unwrap()
        .session;
    let new = m.clear_session(&old.id, labels("new")).await.unwrap();
    let mut rx = events(&m, &old.id);
    let began = until(&mut rx, |b| matches!(b, EventBody::TurnStarted { .. })).await;
    let done = until(&mut rx, terminal).await;
    assert!(began.turn == done.turn);
    assert!(matches!(
        &done.body,
        EventBody::TurnTerminal { failure: None, .. }
    ));
    assert_eq!(m.get_session(&old.id).unwrap().session.turns, 1);
    assert_eq!(m.get_session(&new.id).unwrap().session.turns, 0);
    assert_eq!(new.active_turn_id, None);
}

/// Stopping everything while a process changes its session stops that process too.
#[tokio::test]
async fn stopping_everything_finds_a_process_that_is_handed_over() {
    const NATIVE: &str = "11111111-2222-4333-8444-000000000017";
    for delay in ["0", "5", "20"] {
        let dir = tempfile::tempdir().unwrap();
        let env = [("FAKE_CLAUDE_CLEAR", delay), ("FAKE_CLAUDE_NOTE", "1")];
        let m = manager(dir.path(), &env, LONG).await;
        let s = m
            .create_session(params(dir.path(), NATIVE))
            .await
            .unwrap()
            .session;
        let (cleared, _) = tokio::join!(m.clear_session(&s.id, labels("new")), async {
            tokio::time::sleep(Duration::from_millis(delay.parse().unwrap())).await;
            m.stop_all().await
        });
        // Whichever came first; a clear that came last has a process of its own again.
        if m.live_count() > 0 {
            assert!(cleared.is_ok());
            m.shutdown().await;
        }
        assert_eq!(m.live_count(), 0);
        assert!(noted(dir.path()).iter().all(|p| !alive(p)), "{delay}");
    }
}
