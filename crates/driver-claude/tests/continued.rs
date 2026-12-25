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
