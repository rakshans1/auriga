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
