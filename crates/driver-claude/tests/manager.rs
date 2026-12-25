//! SessionManager end to end against the fake-claude binary.

use auriga_core::{CoreError, ManagerConfig, SessionManager};
use auriga_driver_claude::ClaudeDriver;
use auriga_protocol::rpc::*;
use auriga_protocol::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;

// One blue pixel.
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYPgPAAEDAQAIicLsAAAAAElFTkSuQmCC";

struct Harness {
    mgr: SessionManager,
    work: PathBuf,
    log: PathBuf,
    _dir: tempfile::TempDir,
}

async fn harness_in(dir: tempfile::TempDir, env: &[(&str, &str)], idle: Duration) -> Harness {
    let work = dir.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let log = dir.path().join("stdin.log");
    let mut base = vec![
        ("HOME".to_string(), dir.path().display().to_string()),
        ("FAKE_CLAUDE_LOG".to_string(), log.display().to_string()),
        (
            "ANTHROPIC_API_KEY".to_string(),
            "must-be-stripped".to_string(),
        ),
    ];
    base.extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    let mut cfg = ManagerConfig::new(dir.path().join("data"));
    cfg.path = Some("/usr/bin:/bin".into());
    cfg.base_env = Some(base);
    cfg.idle_timeout = idle;
    cfg.interrupt_timeout = Duration::from_secs(3);
    let driver = Arc::new(ClaudeDriver::with_bin(env!("CARGO_BIN_EXE_fake-claude")));
    let mgr = SessionManager::start(cfg, vec![driver]).await.unwrap();
    Harness {
        mgr,
        work,
        log,
        _dir: dir,
    }
}

async fn harness(env: &[(&str, &str)]) -> Harness {
    harness_in(tempfile::tempdir().unwrap(), env, Duration::from_secs(300)).await
}

impl Harness {
    async fn session(&self, mode: PolicyMode) -> (SessionId, Receiver<Event>) {
        let created = self
            .mgr
            .create_session(SessionCreateParams {
                resume: None,
                source_policy: None,
                strict_resume: false,
                home: None,
                provider: "claude".into(),
                account: None,
                cwd: self.work.display().to_string(),
                model: None,
                effort: None,
                policy: Policy::with_mode(mode),
                labels: [("consumer".to_string(), "test".to_string())].into(),
                env: Default::default(),
                input: None,
            })
            .await
            .unwrap();
        let id = created.session.id;
        let (_, rx) = self
            .mgr
            .subscribe(
                EventFilter {
                    sessions: vec![id.clone()],
                    types: vec![],
                },
                Some(0),
            )
            .unwrap();
        (id, rx)
    }
}

/// Wait for an event matching `pred`, returning it and everything seen before it.
async fn until(
    rx: &mut Receiver<Event>,
    seen: &mut Vec<Event>,
    pred: impl Fn(&Event) -> bool,
) -> Event {
    let fut = async {
        loop {
            let e = rx.recv().await.expect("event stream closed");
            seen.push(e.clone());
            if pred(&e) {
                return e;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(15), fut)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out; saw {:#?}",
                seen.iter().map(|e| e.body.type_name()).collect::<Vec<_>>()
            )
        })
}

fn is_terminal(e: &Event) -> bool {
    matches!(e.body, EventBody::TurnTerminal { .. })
}

fn pending_request(e: &Event) -> Option<Request> {
    match &e.body {
        EventBody::ItemStarted { item } => match &item.body {
            ItemBody::Request(r) if r.state == RequestState::Pending => Some((**r).clone()),
            _ => None,
        },
        _ => None,
    }
}

fn terminal_status(e: &Event) -> TurnStatus {
    match &e.body {
        EventBody::TurnTerminal { status, .. } => *status,
        _ => panic!("not terminal"),
    }
}

fn states(seen: &[Event]) -> Vec<SessionState> {
    seen.iter()
        .filter_map(|e| match &e.body {
            EventBody::SessionState { state, .. } => Some(*state),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn approval_round_trip_and_stale_ids() {
    let h = harness(&[]).await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("please approve this"))
        .await
        .unwrap();
    let req = until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await;
    let req = pending_request(&req).unwrap();
    let Ask::Approval(a) = &req.ask else { panic!() };
    assert_eq!(a.approval_kind, ApprovalKind::File);
    let detail = h.mgr.get_session(&id).unwrap();
    assert_eq!(detail.session.state, SessionState::NeedsYou);
    assert_eq!(detail.pending.len(), 1);
    assert!(detail.session.live);

    let answered = h
        .mgr
        .respond(&req.request_id, Decision::Allow, Some("test".into()))
        .await
        .unwrap();
    assert_eq!(answered.request.state, RequestState::Answered);
    assert_eq!(answered.request.answered_by.as_deref(), Some("test"));
    // A second answer to the same id is stale; an unknown id is not found.
    let again = h
        .mgr
        .respond(&req.request_id, Decision::Deny { message: None }, None)
        .await;
    assert!(
        matches!(again, Err(CoreError::StaleRequest(_))),
        "{again:?}"
    );
    let unknown = h
        .mgr
        .respond(&"req_nope".into(), Decision::Allow, None)
        .await;
    assert!(matches!(unknown, Err(CoreError::NotFound(_))));

    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal_status(&end), TurnStatus::Completed);
    let _ = until(&mut rx, &mut seen, |e| {
        matches!(
            e.body,
            EventBody::SessionState {
                state: SessionState::Done,
                ..
            }
        )
    })
    .await;
    assert_eq!(
        std::fs::read_to_string(h.work.join("hello.txt")).unwrap(),
        "hi"
    );
    assert_eq!(
        states(&seen),
        vec![
            SessionState::Working,
            SessionState::NeedsYou,
            SessionState::Working,
            SessionState::Done
        ]
    );
    let file = seen.iter().find_map(|e| match &e.body {
        EventBody::ItemCompleted { item } if item.kind() == "file_change" => Some(item.clone()),
        _ => None,
    });
    assert_eq!(file.unwrap().status, ItemStatus::Completed);
    // seq is gap-free and cursors increase.
    for w in seen.windows(2) {
        assert_eq!(w[1].seq, w[0].seq + 1);
        assert!(w[1].cursor > w[0].cursor);
    }
    // The API key never reached the CLI, and the consumer did.
    let detail = h.mgr.get_session(&id).unwrap();
    assert!(detail.session.native_id.unwrap().starts_with("fake-"));
}

#[tokio::test]
async fn deny_declines_the_tool_and_deny_and_stop_interrupts() {
    let h = harness(&[]).await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("approve")).await.unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    h.mgr
        .respond(
            &req.request_id,
            Decision::Deny {
                message: Some("not now".into()),
            },
            None,
        )
        .await
        .unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal_status(&end), TurnStatus::Completed);
    let file = seen.iter().find_map(|e| match &e.body {
        EventBody::ItemCompleted { item } if item.kind() == "file_change" => Some(item.clone()),
        _ => None,
    });
    assert_eq!(file.unwrap().status, ItemStatus::Declined);
    assert!(!h.work.join("hello.txt").exists());
    let stdin = std::fs::read_to_string(&h.log).unwrap();
    assert!(
        stdin.contains(r#""behavior":"deny","message":"not now""#),
        "{stdin}"
    );

    h.mgr
        .start_turn(&id, Input::text("approve again"))
        .await
        .unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    h.mgr
        .respond(
            &req.request_id,
            Decision::DenyAndStop { message: None },
            None,
        )
        .await
        .unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal_status(&end), TurnStatus::Interrupted);
}

#[tokio::test]
async fn interrupt_stops_a_streaming_turn() {
    let h = harness(&[]).await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("slow please"))
        .await
        .unwrap();
    until(&mut rx, &mut seen, |e| {
        matches!(e.body, EventBody::ItemDelta { .. })
    })
    .await;
    // A turn started while one runs is queued, and an interrupt drops it.
    let queued = h.mgr.start_turn(&id, Input::text("later")).await.unwrap();
    assert!(queued.queued);
    assert!(h.mgr.interrupt(&id).await.unwrap().interrupted);
    let first = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(first.turn.as_ref(), Some(&queued.turn));
    assert!(
        matches!(&first.body, EventBody::TurnTerminal { failure: Some(f), .. } if f.class == FailureClass::Cancelled)
    );
    let end = until(&mut rx, &mut seen, |e| {
        is_terminal(e) && e.turn != first.turn
    })
    .await;
    assert_eq!(terminal_status(&end), TurnStatus::Interrupted);
    until(&mut rx, &mut seen, |e| {
        matches!(
            e.body,
            EventBody::SessionState {
                state: SessionState::Idle,
                ..
            }
        )
    })
    .await;
    assert!(
        !h.mgr.interrupt(&id).await.unwrap().interrupted,
        "nothing left to interrupt"
    );
    // The process survives an interrupt and takes the next turn.
    h.mgr.start_turn(&id, Input::text("hello")).await.unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal_status(&end), TurnStatus::Completed);
}

#[tokio::test]
async fn interrupt_cancels_a_pending_request() {
    let h = harness(&[]).await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("approve")).await.unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    h.mgr.interrupt(&id).await.unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal_status(&end), TurnStatus::Interrupted);
    let cancelled = seen.iter().any(|e| matches!(&e.body,
        EventBody::ItemCompleted { item } if item.id.as_str() == req.request_id.as_str() && item.status == ItemStatus::Cancelled));
    assert!(cancelled);
    let late = h.mgr.respond(&req.request_id, Decision::Allow, None).await;
    assert!(matches!(late, Err(CoreError::StaleRequest(_))), "{late:?}");
    assert!(!h.work.join("hello.txt").exists());
}

#[tokio::test]
async fn questions_take_answers_only() {
    let h = harness(&[]).await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("ask me")).await.unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    let Ask::Question(q) = &req.ask else {
        panic!("{req:?}")
    };
    assert_eq!(q.questions[0].options[1].label, "Blue");
    let wrong = h.mgr.respond(&req.request_id, Decision::Allow, None).await;
    assert!(matches!(wrong, Err(CoreError::InvalidParams(_))));
    let answers = [("Which color?".to_string(), "Blue".to_string())].into();
    h.mgr
        .respond(&req.request_id, Decision::Answer { answers }, None)
        .await
        .unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
    let said = seen.iter().any(|e| matches!(&e.body,
        EventBody::ItemCompleted { item } if item.body == ItemBody::Message { text: "you chose Blue".into() }));
    assert!(said);
}

#[tokio::test]
async fn session_env_reaches_the_cli_and_is_kept() {
    let h = harness(&[]).await;
    let env_log = h.work.parent().unwrap().join("env.log");
    let created = h
        .mgr
        .create_session(SessionCreateParams {
            resume: None,
            source_policy: None,
            strict_resume: false,
            home: None,
            provider: "claude".into(),
            account: None,
            cwd: h.work.display().to_string(),
            model: None,
            effort: None,
            policy: Policy::with_mode(PolicyMode::Ask),
            labels: [("consumer".to_string(), "test".to_string())].into(),
            env: [
                ("WORKLOG_RUN_ID".to_string(), "run_1".to_string()),
                (
                    "FAKE_CLAUDE_ENV_LOG".to_string(),
                    env_log.display().to_string(),
                ),
                ("SOME_API_KEY".to_string(), "dropped".to_string()),
            ]
            .into(),
            input: None,
        })
        .await
        .unwrap();
    assert_eq!(created.session.env["WORKLOG_RUN_ID"], "run_1");
    let id = created.session.id;
    let (_, mut rx) = h
        .mgr
        .subscribe(
            EventFilter {
                sessions: vec![id.clone()],
                types: vec![],
            },
            Some(0),
        )
        .unwrap();
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("hi")).await.unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
    let vars = std::fs::read_to_string(&env_log).unwrap();
    assert!(vars.lines().any(|l| l == "WORKLOG_RUN_ID=run_1"));
    assert!(!vars.contains("SOME_API_KEY"));
    assert_eq!(
        h.mgr.get_session(&id).unwrap().session.env["WORKLOG_RUN_ID"],
        "run_1"
    );
}

#[tokio::test]
async fn full_policy_answers_by_itself() {
    let h = harness(&[]).await;
    let (id, mut rx) = h.session(PolicyMode::Full).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("approve")).await.unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal_status(&end), TurnStatus::Completed);
    assert!(!states(&seen).contains(&SessionState::NeedsYou));
    let by_policy = seen.iter().any(|e| matches!(&e.body,
        EventBody::ItemCompleted { item: Item { body: ItemBody::Request(r), .. } } if r.answered_by.as_deref() == Some("policy")));
    assert!(by_policy);
    assert!(h.work.join("hello.txt").exists());
}

#[tokio::test]
async fn idle_stop_then_lost_resume_starts_fresh_with_summary() {
    let h = harness_in(
        tempfile::tempdir().unwrap(),
        &[("FAKE_CLAUDE_LOSE_RESUME", "1")],
        Duration::from_millis(300),
    )
    .await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("hello one"))
        .await
        .unwrap();
    assert_eq!(
        terminal_status(&until(&mut rx, &mut seen, is_terminal).await),
        TurnStatus::Completed
    );
    let first_native = h.mgr.get_session(&id).unwrap().session.native_id.unwrap();
    until(
        &mut rx,
        &mut seen,
        |e| matches!(&e.body, EventBody::SessionNotice { code, .. } if code == "idle_stopped"),
    )
    .await;
    assert!(!h.mgr.get_session(&id).unwrap().session.live);

    h.mgr
        .start_turn(&id, Input::text("second turn"))
        .await
        .unwrap();
    let resume_lost = |e: &Event| matches!(&e.body, EventBody::SessionNotice { code, .. } if code == "resume_lost");
    let outcome = until(&mut rx, &mut seen, |e| resume_lost(e) || is_terminal(e)).await;
    assert!(
        resume_lost(&outcome),
        "expected lost resume, got {outcome:?}"
    );
    assert_eq!(
        terminal_status(&until(&mut rx, &mut seen, is_terminal).await),
        TurnStatus::Completed
    );
    let native = h.mgr.get_session(&id).unwrap().session.native_id.unwrap();
    assert_ne!(native, first_native, "a fresh native session");
    let stdin = std::fs::read_to_string(&h.log).unwrap();
    let seeded = stdin.lines().any(|l| {
        l.contains("could not be resumed")
            && l.contains("User: hello one")
            && l.contains("second turn")
    });
    assert!(seeded, "{stdin}");
}

#[tokio::test]
async fn replay_after_cursor_and_restart_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let keep = dir.path().to_path_buf();
    let h = harness_in(dir, &[], Duration::from_secs(300)).await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("approve")).await.unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    // A second client that reconnects after the 2nd event gets the rest, in order.
    let mid = seen[1].cursor;
    let (_, mut rx2) = h
        .mgr
        .subscribe(
            EventFilter {
                sessions: vec![id.clone()],
                types: vec![],
            },
            Some(mid),
        )
        .unwrap();
    let mut replay = Vec::new();
    until(&mut rx2, &mut replay, |e| pending_request(e).is_some()).await;
    assert_eq!(replay.first().unwrap().seq, seen[2].seq);
    assert_eq!(replay.len(), seen.len() - 2);

    // A daemon restart (a second manager on the same store) cancels what was pending.
    let restarted = restart(&keep).await;
    let detail = restarted.get_session(&id).unwrap();
    assert_eq!(detail.session.state, SessionState::Idle);
    assert!(detail.pending.is_empty());
    let late = restarted
        .respond(&req.request_id, Decision::Allow, None)
        .await;
    assert!(matches!(late, Err(CoreError::StaleRequest(_))), "{late:?}");
    let events = restarted
        .read_events(&EventsReadParams {
            session: id.clone(),
            after_seq: 0,
            limit: None,
        })
        .unwrap();
    assert!(events.events.iter().any(
        |e| matches!(&e.body, EventBody::SessionNotice { code, .. } if code == "daemon_restarted")
    ));
}

async fn restart(dir: &Path) -> SessionManager {
    let mut cfg = ManagerConfig::new(dir.join("data"));
    cfg.path = Some("/usr/bin:/bin".into());
    cfg.base_env = Some(vec![]);
    SessionManager::start(
        cfg,
        vec![Arc::new(ClaudeDriver::with_bin(env!(
            "CARGO_BIN_EXE_fake-claude"
        )))],
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn probe_and_missing_binary() {
    let h = harness(&[]).await;
    let p = h.mgr.probe(&"claude".into(), None).await.unwrap();
    assert!(p.signed_in);
    assert_eq!(p.plan.as_deref(), Some("Fake Max"));

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ManagerConfig::new(dir.path().join("data"));
    cfg.path = Some("/nonexistent".into());
    cfg.base_env = Some(vec![]);
    let mgr = SessionManager::start(cfg, vec![Arc::new(ClaudeDriver::new())])
        .await
        .unwrap();
    let list = mgr.providers().await;
    assert!(!list.providers[0].installed);
    let created = mgr
        .create_session(SessionCreateParams {
            resume: None,
            source_policy: None,
            strict_resume: false,
            home: None,
            provider: "claude".into(),
            account: None,
            cwd: dir.path().display().to_string(),
            model: None,
            effort: None,
            policy: Policy::ask(),
            labels: Default::default(),
            env: Default::default(),
            input: Some(Input::text("hi")),
        })
        .await
        .unwrap();
    let events = mgr
        .read_events(&EventsReadParams {
            session: created.session.id,
            after_seq: 0,
            limit: None,
        })
        .unwrap();
    let failure = events.events.iter().find_map(|e| match &e.body {
        EventBody::TurnTerminal { failure, .. } => failure.clone(),
        _ => None,
    });
    assert_eq!(failure.unwrap().class, FailureClass::NotInstalled);
}

#[tokio::test]
async fn image_input_goes_out_as_base64_image_blocks() {
    let h = harness(&[]).await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let file = h.work.join("shot.png");
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(PNG)
        .unwrap();
    std::fs::write(&file, bytes).unwrap();
    let input = Input::text("what is on screen")
        .with_image(ImageInput::base64("image/png", PNG))
        .with_image(ImageInput::path("image/png", file.display().to_string()));
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, input).await.unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal_status(&end), TurnStatus::Completed);
    let stdin = std::fs::read_to_string(&h.log).unwrap();
    let user: serde_json::Value = stdin
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find(|v| v["type"] == "user")
        .unwrap();
    let content = &user["message"]["content"];
    assert_eq!(
        content[0],
        serde_json::json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":PNG}})
    );
    assert!(
        content[1]["source"]["data"]
            .as_str()
            .unwrap()
            .starts_with("iVBORw0KGgo")
    );
    assert_eq!(content[1]["source"]["media_type"], "image/png");
    assert_eq!(content[2]["text"], "what is on screen");
    assert!(seen.iter().any(
        |event| matches!(&event.body, EventBody::TurnStarted { input } if input.images.is_empty())
    ));
    assert!(
        auriga_driver_claude::image_block(&ImageInput::path(
            "image/png",
            file.display().to_string()
        ))
        .is_err()
    );
}

#[tokio::test]
async fn invalid_initial_image_leaves_no_session_or_events() {
    let h = harness(&[]).await;
    let cursor = h.mgr.cursor();
    let params = serde_json::from_value(serde_json::json!({
        "provider":"claude","cwd":h.work,
        "input":{"text":"private","images":[{"media_type":"image/png","data":PNG,"path":h.work.join("private.png")}]}
    })).unwrap();
    let err = h.mgr.create_session(params).await.unwrap_err().to_string();
    assert!(!err.contains("private") && !err.contains(PNG));
    assert!(
        h.mgr
            .list_sessions(&SessionListParams::default())
            .unwrap()
            .sessions
            .is_empty()
    );
    assert_eq!(cursor, h.mgr.cursor());
    assert!(!h.log.exists());
}
