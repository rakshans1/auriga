//! SessionManager end to end against the fake-codex app-server.

use auriga_core::{CoreError, ManagerConfig, SessionManager};
use auriga_driver_codex::CodexDriver;
use auriga_protocol::rpc::*;
use auriga_protocol::*;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;

// One blue pixel.
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYPgPAAEDAQAIicLsAAAAAElFTkSuQmCC";

struct Harness {
    mgr: SessionManager,
    driver: Arc<CodexDriver>,
    work: PathBuf,
    log: PathBuf,
    _dir: tempfile::TempDir,
}

async fn harness_with(env: &[(&str, &str)], idle: Duration) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let log = dir.path().join("stdin.log");
    let mut base = vec![
        ("HOME".to_string(), dir.path().display().to_string()),
        ("FAKE_CODEX_LOG".to_string(), log.display().to_string()),
        ("OPENAI_API_KEY".to_string(), "must-be-stripped".to_string()),
    ];
    base.extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    let mut cfg = ManagerConfig::new(dir.path().join("data"));
    cfg.path = Some("/usr/bin:/bin".into());
    cfg.base_env = Some(base);
    cfg.idle_timeout = idle;
    cfg.interrupt_timeout = Duration::from_secs(3);
    let driver = Arc::new(CodexDriver::with_bin(env!("CARGO_BIN_EXE_fake-codex")));
    let mgr = SessionManager::start(cfg, vec![driver.clone()])
        .await
        .unwrap();
    Harness {
        mgr,
        driver,
        work,
        log,
        _dir: dir,
    }
}

async fn harness() -> Harness {
    harness_with(&[], Duration::from_secs(300)).await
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
                provider: "codex".into(),
                account: None,
                cwd: self.work.display().to_string(),
                model: None,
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

    fn log(&self) -> String {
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

fn pending_request(e: &Event) -> Option<Request> {
    match &e.body {
        EventBody::ItemStarted { item } => match &item.body {
            ItemBody::Request(r) if r.state == RequestState::Pending => Some((**r).clone()),
            _ => None,
        },
        _ => None,
    }
}

fn terminal(e: &Event) -> (TurnStatus, Option<Failure>) {
    match &e.body {
        EventBody::TurnTerminal {
            status, failure, ..
        } => (*status, failure.clone()),
        _ => panic!("not terminal"),
    }
}

fn messages(seen: &[Event]) -> Vec<String> {
    seen.iter()
        .filter_map(|e| match &e.body {
            EventBody::ItemCompleted { item } => match &item.body {
                ItemBody::Message { text } => Some(text.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn claudes_permission_mode_is_refused() {
    let h = harness().await;
    let p = serde_json::from_value(serde_json::json!({
        "provider": "codex", "cwd": h.work, "policy": {"claude_permission_mode": "default"},
    }))
    .unwrap();
    let refused = h.mgr.create_session(p).await;
    assert!(matches!(refused, Err(CoreError::InvalidParams(_))));
}

#[tokio::test]
async fn file_approval_round_trip_and_stale_ids() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("write hello"))
        .await
        .unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    let Ask::Approval(a) = &req.ask else {
        panic!("approval")
    };
    assert_eq!(a.approval_kind, ApprovalKind::File);
    assert_eq!(
        h.mgr.get_session(&id).unwrap().session.state,
        SessionState::NeedsYou
    );
    h.mgr
        .respond(&req.request_id, Decision::Allow, Some("test".into()))
        .await
        .unwrap();
    let (status, _) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Completed);
    assert_eq!(
        std::fs::read_to_string(h.work.join("hello.txt")).unwrap(),
        "hi\n"
    );
    assert!(messages(&seen).contains(&"created hello.txt".to_string()));
    let late = h.mgr.respond(&req.request_id, Decision::Allow, None).await;
    assert!(matches!(late, Err(CoreError::StaleRequest(_))), "{late:?}");
    // The native id is the codex thread; usage and limits arrived as items.
    assert!(h.mgr.get_session(&id).unwrap().session.native_id.is_some());
    assert!(seen.iter().any(|e| matches!(&e.body,
        EventBody::ItemCompleted { item } if matches!(item.body, ItemBody::RateLimit(_)))));
    assert!(seen.iter().any(|e| matches!(&e.body,
        EventBody::TurnTerminal { usage: Some(u), .. } if u.input_tokens > 0)));
    // API keys never reach the app-server.
    assert!(h.log().contains("\"api_key\":false"), "{}", h.log());
}

#[tokio::test]
async fn deny_declines_and_deny_and_stop_interrupts() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("run touch b.txt"))
        .await
        .unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    let Ask::Approval(a) = &req.ask else {
        panic!("approval")
    };
    assert_eq!(a.title, "Run `touch b.txt`");
    h.mgr
        .respond(&req.request_id, Decision::Deny { message: None }, None)
        .await
        .unwrap();
    let (status, _) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Completed);
    assert!(seen.iter().any(|e| matches!(&e.body,
        EventBody::ItemCompleted { item } if item.status == ItemStatus::Declined
            && matches!(item.body, ItemBody::Command { .. }))));
    assert!(h.log().contains("\"decision\":\"decline\""));

    h.mgr
        .start_turn(&id, Input::text("run rm -rf x"))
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
    let (status, _) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Interrupted);
    assert!(h.log().contains("\"decision\":\"cancel\""));
}

#[tokio::test]
async fn steer_then_interrupt() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    let turn = h
        .mgr
        .start_turn(&id, Input::text("slow"))
        .await
        .unwrap()
        .turn;
    until(&mut rx, &mut seen, |e| {
        matches!(e.body, EventBody::ItemDelta { .. })
    })
    .await;
    let missing = Input::text("missing").with_image(ImageInput {
        media_type: "image/png".into(),
        ..Default::default()
    });
    assert!(auriga_driver_codex::turn_input(&missing).is_err());
    assert!(h.mgr.steer_turn(&id, missing.clone(), &turn).await.is_err());
    assert!(h.mgr.start_turn(&id, missing).await.is_err());
    assert_eq!(h.mgr.get_session(&id).unwrap().session.turns, 1);
    let steer = Input::text("and blue").with_image(ImageInput::base64("image/png", PNG));
    assert!(
        h.mgr
            .steer_turn(&id, steer.clone(), &TurnId::from("stale"))
            .await
            .is_err()
    );
    assert!(!h.log().contains("turn/steer"));
    assert_eq!(
        h.mgr.steer_turn(&id, steer, &turn).await.unwrap().turn,
        turn
    );
    let (status, _) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Completed);
    assert!(messages(&seen).contains(&"steered: and blue".to_string()));
    assert!(
        h.log()
            .lines()
            .any(|line| line.contains("\"method\":\"turn/steer\"") && line.contains(PNG))
    );

    h.mgr
        .start_turn(&id, Input::text("slow again"))
        .await
        .unwrap();
    until(&mut rx, &mut seen, |e| {
        matches!(e.body, EventBody::ItemDelta { .. })
    })
    .await;
    assert!(h.mgr.interrupt(&id).await.unwrap().interrupted);
    let (status, _) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Interrupted);
    assert!(h.log().contains("\"method\":\"turn/interrupt\""));
    // The process stays up for the next turn.
    h.mgr.start_turn(&id, Input::text("hello")).await.unwrap();
    let (status, _) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Completed);
}

#[tokio::test]
async fn questions_take_answers() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("question please"))
        .await
        .unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    assert!(matches!(req.ask, Ask::Question(_)));
    assert!(matches!(
        h.mgr.respond(&req.request_id, Decision::Allow, None).await,
        Err(CoreError::InvalidParams(_))
    ));
    let answers = [("Which color?".to_string(), "Blue".to_string())].into();
    h.mgr
        .respond(&req.request_id, Decision::Answer { answers }, None)
        .await
        .unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
    assert!(messages(&seen).contains(&"answer: Blue".to_string()));
}

#[tokio::test]
async fn full_answers_by_itself_but_always_ask_waits() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Full).await;
    let mut seen = Vec::new();
    h.mgr
        .start_turn(&id, Input::text("run cargo test"))
        .await
        .unwrap();
    let (status, _) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Completed);
    assert!(messages(&seen).contains(&"accept: cargo test".to_string()));
    h.mgr
        .start_turn(&id, Input::text("run git push origin main"))
        .await
        .unwrap();
    let req = pending_request(&until(&mut rx, &mut seen, |e| pending_request(e).is_some()).await)
        .unwrap();
    h.mgr
        .respond(&req.request_id, Decision::Allow, None)
        .await
        .unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
}

#[tokio::test]
async fn sessions_of_one_account_share_one_app_server() {
    let h = harness().await;
    let (a, mut ra) = h.session(PolicyMode::Ask).await;
    let (b, mut rb) = h.session(PolicyMode::Ask).await;
    let (mut sa, mut sb) = (Vec::new(), Vec::new());
    h.mgr.start_turn(&a, Input::text("hello a")).await.unwrap();
    h.mgr.start_turn(&b, Input::text("hello b")).await.unwrap();
    until(&mut ra, &mut sa, is_terminal).await;
    until(&mut rb, &mut sb, is_terminal).await;
    assert_eq!(messages(&sa), ["echo: hello a"]);
    assert_eq!(messages(&sb), ["echo: hello b"]);
    assert_eq!(h.driver.live_servers().await, 1);
    assert_eq!(h.log().matches("\"spawn\"").count(), 1);
    // Closing one session leaves the other's thread running on the same server.
    h.mgr.close_session(&a).await.unwrap();
    h.mgr.start_turn(&b, Input::text("again")).await.unwrap();
    until(&mut rb, &mut sb, is_terminal).await;
    assert_eq!(h.log().matches("\"spawn\"").count(), 1);
    assert!(h.log().contains("\"method\":\"thread/unsubscribe\""));
}

#[tokio::test]
async fn idle_stop_then_lost_resume_starts_fresh_with_summary() {
    let h = harness_with(
        &[("FAKE_CODEX_LOSE_RESUME", "1")],
        Duration::from_millis(300),
    )
    .await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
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
    // The last session gone, the app-server goes too.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(h.driver.live_servers().await, 0);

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
    let (status, _) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Completed);
    let native = h.mgr.get_session(&id).unwrap().session.native_id.unwrap();
    assert_ne!(native, first);
    let log = h.log();
    assert!(
        log.lines().any(|l| l.contains("could not be resumed")
            && l.contains("User: hello one")
            && l.contains("second turn")),
        "{log}"
    );
}

#[tokio::test]
async fn usage_limit_leaves_the_session_limited() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, Input::text("limit")).await.unwrap();
    let (status, failure) = terminal(&until(&mut rx, &mut seen, is_terminal).await);
    assert_eq!(status, TurnStatus::Failed);
    let f = failure.unwrap();
    assert_eq!(f.class, FailureClass::UsageLimit);
    assert_eq!(f.reset_at.as_deref(), Some("2026-12-10T10:44:42.000Z"));
    let e = until(&mut rx, &mut seen, |e| {
        matches!(e.body, EventBody::SessionState { .. })
    })
    .await;
    assert!(
        matches!(&e.body, EventBody::SessionState { state: SessionState::Idle, limited: Some(l) }
        if l.reset_at.as_deref() == Some("2026-12-10T10:44:42.000Z"))
    );
}

#[tokio::test]
async fn probe_reads_account_and_limits() {
    let h = harness().await;
    let p = h.mgr.probe(&"codex".into(), None).await.unwrap();
    assert!(p.signed_in);
    assert_eq!(p.plan.as_deref(), Some("plus"));
    assert_eq!(p.version.as_deref(), Some("0.167.0"));
    assert_eq!(p.models, ["fake-model"]);
    assert_eq!(p.limits.unwrap().windows[0].used_percent, Some(42.0));
    let providers = h.mgr.providers().await;
    assert_eq!(providers.providers[0].id.as_str(), "codex");
}

#[tokio::test]
async fn image_input_goes_out_as_data_url() {
    let h = harness().await;
    let (id, mut rx) = h.session(PolicyMode::Ask).await;
    let input = Input::text("what is on screen").with_image(ImageInput::base64("image/png", PNG));
    let mut seen = Vec::new();
    h.mgr.start_turn(&id, input).await.unwrap();
    until(&mut rx, &mut seen, is_terminal).await;
    let log = h.log();
    let start: serde_json::Value = log
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find(|v| v["method"] == "turn/start")
        .unwrap();
    assert_eq!(
        start["params"]["input"],
        serde_json::json!([
            {"type":"text","text":"what is on screen","text_elements":[]},
            {"type":"image","url":format!("data:image/png;base64,{PNG}")}
        ])
    );
}

#[tokio::test]
async fn rejected_attachment_leaves_no_turn_or_replay() {
    let h = harness().await;
    let (id, _) = h.session(PolicyMode::Ask).await;
    let cursor = h.mgr.cursor();
    for image in [
        ImageInput::base64("image/png", ""),
        ImageInput::base64("image/png", "not base64"),
        ImageInput::base64("image/jpeg", PNG),
        ImageInput::path("image/png", "/tmp/frame.png"),
    ] {
        let input = Input::text("private")
            .with_image(ImageInput::base64("image/png", PNG))
            .with_image(image);
        assert!(auriga_driver_codex::turn_input(&input).is_err());
        assert!(h.mgr.start_turn(&id, input).await.is_err());
    }
    let session = h.mgr.get_session(&id).unwrap().session;
    assert_eq!(session.turns, 0);
    assert!(session.title.is_none());
    assert_eq!(h.mgr.cursor(), cursor);
    assert!(h.log().is_empty());
}
