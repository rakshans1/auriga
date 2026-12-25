//! SessionManager end to end against the fake-acp binary.

use auriga_core::{CoreError, ManagerConfig, SessionManager};
use auriga_driver_acp::AcpDriver;
use auriga_driver_acp::agents::plain;
use auriga_protocol::rpc::*;
use auriga_protocol::*;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;

const PROVIDER: &str = "acp:fake";

// One blue pixel.
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYPgPAAEDAQAIicLsAAAAAElFTkSuQmCC";

struct Harness {
    mgr: SessionManager,
    work: PathBuf,
    log: PathBuf,
    _dir: tempfile::TempDir,
}

fn driver() -> AcpDriver {
    AcpDriver::with_bin(
        plain("fake", "fake-acp", |_| vec!["acp".into()]),
        env!("CARGO_BIN_EXE_fake-acp"),
    )
}

async fn harness_with(env: &[(&str, &str)], idle: Duration) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let log = dir.path().join("stdin.log");
    let mut base = vec![
        ("HOME".to_string(), dir.path().display().to_string()),
        ("FAKE_ACP_LOG".to_string(), log.display().to_string()),
        ("GEMINI_API_KEY".to_string(), "must-be-stripped".to_string()),
    ];
    base.extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    let mut cfg = ManagerConfig::new(dir.path().join("data"));
    cfg.path = Some("/usr/bin:/bin".into());
    cfg.base_env = Some(base);
    cfg.idle_timeout = idle;
    cfg.interrupt_timeout = Duration::from_secs(3);
    let mgr = SessionManager::start(cfg, vec![Arc::new(driver())])
        .await
        .unwrap();
    Harness {
        mgr,
        work,
        log,
        _dir: dir,
    }
}

async fn harness() -> Harness {
    harness_with(&[], Duration::from_secs(300)).await
}

impl Harness {
    async fn session(&self, mode: PolicyMode, model: Option<&str>) -> (SessionId, Receiver<Event>) {
        let created = self
            .mgr
            .create_session(SessionCreateParams {
                resume: None,
                source_policy: None,
                strict_resume: false,
                home: None,
                provider: PROVIDER.into(),
                account: None,
                cwd: self.work.display().to_string(),
                model: model.map(str::to_owned),
                effort: None,
                policy: Policy::with_mode(mode),
                labels: Default::default(),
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

    fn stdin(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }
}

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

fn terminal(e: &Event) -> (TurnStatus, Option<FailureClass>) {
    match &e.body {
        EventBody::TurnTerminal {
            status, failure, ..
        } => (*status, failure.as_ref().map(|f| f.class)),
        _ => panic!("not terminal"),
    }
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

fn completed<'a>(seen: &'a [Event], kind: &str) -> Vec<&'a Item> {
    seen.iter()
        .filter_map(|e| match &e.body {
            EventBody::ItemCompleted { item } if item.kind() == kind => Some(item),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn text_turn_streams_and_strips_keys() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask, Some("fake-2")).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("hello")).await.unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal(&end), (TurnStatus::Completed, None));
    let msg = completed(&seen, "message");
    assert_eq!(
        msg[0].body,
        ItemBody::Message {
            text: "hi there".into()
        }
    );
    match &end.body {
        EventBody::TurnTerminal { usage: Some(u), .. } => {
            assert_eq!(u.input_tokens, 10);
            assert_eq!(u.cost_usd, Some(0.0001));
        }
        other => panic!("{other:?}"),
    }
    let info = h.mgr.get_session(&id).unwrap().session;
    assert!(info.native_id.unwrap().starts_with("fake-"));
    assert_eq!(info.model.as_deref(), Some("fake-2"));
    let log = h.stdin();
    let first: serde_json::Value = serde_json::from_str(log.lines().next().unwrap()).unwrap();
    assert_eq!(first["gemini_key"], false, "API keys are stripped");
    assert_eq!(first["argv"], serde_json::json!(["acp"]));
    assert!(log.contains(r#""method":"session/set_model""#), "{log}");
    assert!(log.contains(r#""terminal":false"#));
}

#[tokio::test]
async fn unknown_model_fails_the_turn() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask, Some("nope")).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("hello")).await.unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(
        terminal(&end),
        (TurnStatus::Failed, Some(FailureClass::ProviderError))
    );
}

#[tokio::test]
async fn approvals_allow_session_and_deny() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask, None).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("write it"))
        .await
        .unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    let Ask::Approval(a) = &req.ask else { panic!() };
    assert_eq!(a.approval_kind, ApprovalKind::File);
    assert_eq!(a.item_id.as_ref().unwrap().as_str(), "call-1");
    assert!(a.title.starts_with("Write /"), "{}", a.title);
    assert_eq!(
        h.mgr.get_session(&id).unwrap().session.state,
        SessionState::NeedsYou
    );
    h.mgr
        .respond(&req.request_id, Decision::Allow, None)
        .await
        .unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal(&end).0, TurnStatus::Completed);
    assert_eq!(
        std::fs::read_to_string(h.work.join("hello.txt")).unwrap(),
        "hi"
    );
    let files = completed(&seen, "file_change");
    assert_eq!(files[0].status, ItemStatus::Completed);
    let ItemBody::FileChange { changes } = &files[0].body else {
        panic!()
    };
    assert_eq!(changes[0].kind, FileChangeKind::Add);
    assert_eq!(changes[0].diff.as_deref(), Some("+hi\n"));
    assert!(h.stdin().contains(r#""optionId":"allow-once""#));

    std::fs::remove_file(h.work.join("hello.txt")).unwrap();
    h.mgr
        .start_turn(&id, Input::text("write again"))
        .await
        .unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    h.mgr
        .respond(
            &req.request_id,
            Decision::AllowForSession { rule: None },
            None,
        )
        .await
        .unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
    assert!(h.stdin().contains(r#""optionId":"allow-session""#));

    seen.clear();
    h.mgr
        .start_turn(&id, Input::text("write no"))
        .await
        .unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    h.mgr
        .respond(&req.request_id, Decision::Deny { message: None }, None)
        .await
        .unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal(&end).0, TurnStatus::Completed);
    assert_eq!(
        completed(&seen, "file_change")[0].status,
        ItemStatus::Declined
    );
    assert!(h.stdin().contains(r#""optionId":"reject-once""#));
}

#[tokio::test]
async fn deny_and_stop_cancels_the_turn() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask, None).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("write it"))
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
    assert_eq!(terminal(&end).0, TurnStatus::Interrupted);
    let log = h.stdin();
    assert!(
        log.contains(r#""outcome":{"outcome":"cancelled"}"#),
        "{log}"
    );
    assert!(log.contains(r#""method":"session/cancel""#));
    assert!(!h.work.join("hello.txt").exists());
}

#[tokio::test]
async fn interrupt_cancels_a_running_command() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask, None).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("sleep")).await.unwrap();
    until(
        &mut rx,
        &mut seen,
        |e| matches!(&e.body, EventBody::ItemStarted { item } if item.kind() == "command"),
    )
    .await;
    assert!(h.mgr.interrupt(&id).await.unwrap().interrupted);
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal(&end).0, TurnStatus::Interrupted);
    let cmd = completed(&seen, "command");
    assert_eq!(cmd[0].status, ItemStatus::Failed);
    // The process takes the next turn.
    h.mgr.start_turn(&id, Input::text("hello")).await.unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal(&end).0, TurnStatus::Completed);
}

#[tokio::test]
async fn full_policy_answers_by_itself() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Full, None).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("write it"))
        .await
        .unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal(&end).0, TurnStatus::Completed);
    let req = completed(&seen, "request");
    let ItemBody::Request(r) = &req[0].body else {
        panic!()
    };
    assert_eq!(r.answered_by.as_deref(), Some("policy"));
    assert!(h.work.join("hello.txt").exists());
}

#[tokio::test]
async fn quota_errors_are_usage_limits() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask, None).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("limit")).await.unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(
        terminal(&end),
        (TurnStatus::Failed, Some(FailureClass::UsageLimit))
    );
    let info = h.mgr.get_session(&id).unwrap().session;
    assert_eq!(info.state, SessionState::Idle);
    assert!(info.limited.is_some());
}

#[tokio::test]
async fn idle_stop_then_resume_loads_the_session() {
    let h = harness_with(&[], Duration::from_millis(300)).await;
    let (id, mut rx) = h.session(PolicyMode::Ask, None).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("hello one"))
        .await
        .unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
    let native = h.mgr.get_session(&id).unwrap().session.native_id.unwrap();
    until(
        &mut rx,
        &mut seen,
        |e| matches!(&e.body, EventBody::SessionNotice { code, .. } if code == "idle_stopped"),
    )
    .await;
    seen.clear();
    h.mgr
        .start_turn(&id, Input::text("hello two"))
        .await
        .unwrap();
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal(&end).0, TurnStatus::Completed, "{:?}", end.body);
    assert_eq!(
        h.mgr.get_session(&id).unwrap().session.native_id.unwrap(),
        native
    );
    assert!(!seen.iter().any(
        |e| matches!(&e.body, EventBody::SessionNotice { code, .. } if code == "resume_lost")
    ));
    // The replayed history is not emitted again.
    let texts: Vec<_> = completed(&seen, "message")
        .iter()
        .map(|i| i.body.clone())
        .collect();
    assert_eq!(
        texts,
        vec![ItemBody::Message {
            text: "hi there".into()
        }]
    );
    assert!(h.stdin().contains(r#""method":"session/load""#));
}

#[tokio::test]
async fn lost_resume_starts_fresh_with_summary() {
    let h = harness_with(&[("FAKE_ACP_LOSE", "1")], Duration::from_millis(300)).await;
    let (id, mut rx) = h.session(PolicyMode::Ask, None).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("hello one"))
        .await
        .unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
    let first = h.mgr.get_session(&id).unwrap().session.native_id.unwrap();
    until(
        &mut rx,
        &mut seen,
        |e| matches!(&e.body, EventBody::SessionNotice { code, .. } if code == "idle_stopped"),
    )
    .await;
    h.mgr
        .start_turn(&id, Input::text("second turn"))
        .await
        .unwrap();
    until(
        &mut rx,
        &mut seen,
        |e| matches!(&e.body, EventBody::SessionNotice { code, .. } if code == "resume_lost"),
    )
    .await;
    let end = until(&mut rx, &mut seen, is_terminal).await;
    assert_eq!(terminal(&end).0, TurnStatus::Completed);
    let native = h.mgr.get_session(&id).unwrap().session.native_id.unwrap();
    assert_ne!(native, first);
    let log = h.stdin();
    assert!(
        log.lines().any(|l| l.contains("could not be resumed")
            && l.contains("User: hello one")
            && l.contains("second turn")),
        "{log}"
    );
}

#[tokio::test]
async fn probe_and_steer() {
    let h = harness().await;
    let p = h.mgr.probe(&PROVIDER.into(), None).await.unwrap();
    assert!(p.signed_in, "{p:?}");
    let (id, mut rx) = h.session(PolicyMode::Ask, None).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("sleep")).await.unwrap();
    until(
        &mut rx,
        &mut seen,
        |e| matches!(&e.body, EventBody::ItemStarted { item } if item.kind() == "command"),
    )
    .await;
    // A plain ACP agent cannot take input mid-turn: say so, do not drop it silently.
    assert!(h.mgr.steer(&id, Input::text("more")).await.is_err());
    h.mgr.interrupt(&id).await.unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
}

#[tokio::test]
async fn image_input_is_unsupported() {
    let h = harness().await;
    let (id, _) = h.session(PolicyMode::Ask, Some("fake-2")).await;
    let cursor = h.mgr.cursor();
    let input = Input::text("hello").with_image(ImageInput::base64("image/png", PNG));
    let err = h.mgr.start_turn(&id, input).await.unwrap_err();
    assert!(matches!(err, CoreError::Failure(f) if f.class == FailureClass::ProviderError));
    assert_eq!(h.mgr.cursor(), cursor);
    assert_eq!(h.mgr.get_session(&id).unwrap().session.turns, 0);
    assert!(h.stdin().is_empty());
}
