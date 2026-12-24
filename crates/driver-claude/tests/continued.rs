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
    let driver = Arc::new(ClaudeDriver::with_bin(env!("CARGO_BIN_EXE_fake-claude")));
    SessionManager::start(cfg, vec![driver]).await.unwrap()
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
