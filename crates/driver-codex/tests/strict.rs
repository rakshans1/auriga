//! Exercise strict adoption through the app-server wire, with only synthetic local data.
use auriga_core::{Driver, DriverEvent, SessionSpec, StrictCheck, StrictOpened};
use auriga_driver_codex::CodexDriver;
use auriga_protocol::{Failure, FailureClass, ImageInput, Input, Policy, TurnStatus, rpc::Account};
use serde_json::{Value, json};
use std::{fs, path::PathBuf, time::Duration};

const THREAD: &str = "00000000-0000-7000-8000-000000000001";
const FIRST: &str = "00000000-0000-7000-8000-000000000002";
const LAST: &str = "00000000-0000-7000-8000-000000000003";

struct Fixture {
    _dir: tempfile::TempDir,
    state: PathBuf,
    log: PathBuf,
    spec: SessionSpec,
    check: StrictCheck,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let home = root.join(".codex");
        let cwd = root.join("project");
        let log = root.join("log");
        let state = root.join("thread.json");
        fs::create_dir_all(home.join("sessions")).unwrap();
        fs::create_dir(&cwd).unwrap();
        let path = home.join(format!("sessions/rollout-{THREAD}.jsonl"));
        fs::write(
            &path,
            format!(
                "{}\n",
                json!({"type":"session_meta","payload":{"id":THREAD,"cwd":cwd}})
            ),
        )
        .unwrap();
        let spec = SessionSpec {
            session: "session".into(),
            cwd,
            model: Some("fake-model".into()),
            effort: Some("high".into()),
            policy: Policy::default(),
            account: Account {
                id: "default".into(),
                provider: "codex".into(),
                dir: None,
            },
            resume: Some(THREAD.into()),
            from_shell: Vec::new(),
            cli_path: None,
            env: [
                ("HOME".into(), root.display().to_string()),
                ("CODEX_HOME".into(), home.display().to_string()),
                ("FAKE_CODEX_LOG".into(), log.display().to_string()),
                ("FAKE_CODEX_THREAD".into(), state.display().to_string()),
            ]
            .into(),
        };
        let check = StrictCheck {
            commitment: None,
            source_policy: None,
            home: home.display().to_string(),
            path: Some(path.display().to_string()),
            history: Some((2, LAST.into())),
            reopen: false,
            worker: None,
        };
        Self {
            _dir: dir,
            state,
            log,
            spec,
            check,
        }
    }

    fn seed(&self, edit: impl FnOnce(&mut Value)) {
        let turn = |id: &str| {
            json!({
                "id":id, "status":"completed", "itemsView":"full", "items":[
                    {"type":"userMessage","content":[{"type":"text","text":"hi"}]},
                    {"type":"agentMessage","text":"ok"}
                ]
            })
        };
        let mut result = json!({
            "thread": {
                "id":THREAD, "cwd":self.spec.cwd, "path":self.check.path,
                "model":"fake-model", "reasoningEffort":"high",
                "status":{"type":"idle"},
                "turns":[turn(FIRST),turn(LAST)]
            },
            "model":self.spec.model, "reasoningEffort":self.spec.effort, "cwd":self.spec.cwd
        });
        edit(&mut result);
        fs::write(&self.state, result.to_string()).unwrap();
    }

    async fn open(&self) -> Result<StrictOpened, Failure> {
        CodexDriver::with_bin(env!("CARGO_BIN_EXE_fake-codex"))
            .open_strict(self.spec.clone(), self.check.clone())
            .await
    }

    fn calls(&self, method: &str) -> Vec<Value> {
        fs::read_to_string(&self.log)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|v| v["method"] == method)
            .map(|v| v["params"].clone())
            .collect()
    }

    fn no_prompt_or_fresh_thread(&self) {
        assert!(self.calls("thread/start").is_empty());
        assert!(self.calls("turn/start").is_empty());
        assert!(self.calls("turn/steer").is_empty());
    }
}

#[tokio::test]
async fn import_checks_all_pages_and_reopens_the_original_history_after_a_turn() {
    let mut f = Fixture::new();
    f.seed(|r| {
        r["thread"]["historyMode"] = json!("paginated");
        r["thread"]["status"]["type"] = json!("notLoaded");
    });
    let mut adopted = f.open().await.unwrap();
    assert_eq!(adopted.native_id, THREAD);
    assert_eq!(Some(&adopted.path), f.check.path.as_ref());
    assert_eq!(f.calls("thread/read")[0]["includeTurns"], true);
    assert!(
        f.calls("thread/turns/list")
            .iter()
            .any(|p| p["cursor"] == "1")
    );
    let params = &f.calls("thread/resume")[0];
    assert_eq!(params["threadId"], THREAD);
    assert_eq!(params["excludeTurns"], false);
    // Supplying these can override stale metadata or select a different rollout.
    for override_key in ["model", "cwd", "path", "history"] {
        assert!(params.get(override_key).is_none(), "{override_key}");
    }
    f.no_prompt_or_fresh_thread();
    adopted
        .opened
        .live
        .start(&Input::text("next"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let DriverEvent::TurnEnded { status, .. } =
                adopted.opened.events.recv().await.unwrap()
            {
                assert_eq!(status, TurnStatus::Completed);
                break;
            }
        }
    })
    .await
    .unwrap();
    let updated = adopted
        .opened
        .live
        .history_checkpoint(&adopted.commitment, TurnStatus::Completed)
        .await
        .unwrap();
    assert_eq!(updated.turn_count, 3);
    assert_ne!(updated.sha256, adopted.commitment.sha256);
    f.check.commitment = Some(updated);
    adopted.opened.live.close().await.unwrap();
    assert_eq!(f.calls("thread/unsubscribe")[0]["threadId"], THREAD);
    // The import anchor stays fixed while the commitment covers all three turns.
    f.check.reopen = true;
    let reopened = f.open().await.unwrap();
    reopened.opened.live.close().await.unwrap();
    assert_eq!(f.calls("thread/resume").len(), 2);
    assert!(f.calls("thread/start").is_empty());
    let starts = f.calls("turn/start");
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0]["threadId"], THREAD);
    assert_eq!(starts[0]["input"][0]["text"], "next");
}

#[tokio::test]
async fn wrong_account_home_or_stale_read_never_reaches_resume() {
    let mut f = Fixture::new();
    f.seed(|_| {});
    f.check.home = f.spec.cwd.display().to_string();
    assert!(f.open().await.is_err());
    assert!(f.calls("thread/resume").is_empty());
    f.no_prompt_or_fresh_thread();

    for (pointer, value) in [
        ("/thread/id", json!("missing")),
        ("/thread/cwd", json!("/wrong")),
        ("/thread/path", json!("/wrong")),
        ("/thread/status/type", json!("active")),
        ("/thread/turns", json!([])),
        ("/thread/turns/0/status", json!("inProgress")),
        ("/thread/turns/0/items", json!([])),
        ("/thread/turns/0/items", json!([{"type":"userMessage"}])),
        ("/thread/turns/0/itemsView", json!("summary")),
        ("/thread/turns/0/id", json!(LAST)),
        ("/thread/model", json!("unexpected")),
        ("/thread/reasoningEffort", json!("low")),
        ("/thread/turns/1/id", json!("wrong-last")),
        ("/thread/turns/1/status", json!("failed")),
    ] {
        let f = Fixture::new();
        f.seed(|r| *r.pointer_mut(pointer).unwrap() = value);
        assert!(f.open().await.is_err(), "{pointer}");
        assert!(f.calls("thread/resume").is_empty(), "{pointer}");
        f.no_prompt_or_fresh_thread();
    }
}

#[tokio::test]
async fn rejects_extra_turns_on_import_and_replaced_prefix_on_reopen() {
    for (reopen, count, last) in [(false, 1, FIRST), (false, 2, FIRST), (true, 1, LAST)] {
        let mut f = Fixture::new();
        f.seed(|r| r["thread"]["historyMode"] = json!("paginated"));
        f.check.history = Some((count, last.into()));
        f.check.reopen = reopen;
        assert!(f.open().await.is_err());
        assert!(f.calls("thread/resume").is_empty());
        f.no_prompt_or_fresh_thread();
    }
}

#[tokio::test]
async fn resumed_metadata_must_still_match_after_a_verified_read() {
    for (pointer, value) in [
        ("/thread/id", json!("00000000-0000-7000-8000-000000000004")),
        ("/thread/cwd", json!("/wrong")),
        ("/thread/path", json!("/wrong")),
        ("/thread/status/type", json!("active")),
        ("/thread/turns/1/id", json!("replaced")),
        ("/thread/turns/0/id", json!("different-first")),
        (
            "/thread/turns/0/items/0/content/0/text",
            json!("different prompt"),
        ),
        ("/thread/turns/1/items/1/text", json!("different reply")),
        ("/model", json!("other")),
        ("/reasoningEffort", json!("low")),
        ("/cwd", json!("/wrong")),
    ] {
        let f = Fixture::new();
        f.seed(|r| {
            let mut resume = r.clone();
            *resume.pointer_mut(pointer).unwrap() = value;
            r["resume"] = resume;
        });
        assert!(f.open().await.is_err(), "{pointer}");
        assert_eq!(f.calls("thread/resume").len(), 1, "{pointer}");
        f.no_prompt_or_fresh_thread();
    }
}

#[tokio::test]
async fn missing_rollout_and_failed_detach_propagate() {
    let mut f = Fixture::new();
    f.seed(|_| {});
    f.spec
        .env
        .insert("FAKE_CODEX_LOSE_RESUME".into(), "1".into());
    assert_eq!(
        f.open().await.err().unwrap().class,
        FailureClass::ResumeLost
    );
    f.spec.env.remove("FAKE_CODEX_LOSE_RESUME");
    f.spec
        .env
        .insert("FAKE_CODEX_FAIL_UNSUBSCRIBE".into(), "1".into());
    assert!(f.open().await.unwrap().opened.live.close().await.is_err());
    f.no_prompt_or_fresh_thread();
}

#[tokio::test]
async fn explicit_fresh_strict_start_returns_a_pinned_path_without_a_prompt() {
    let mut f = Fixture::new();
    f.spec.resume = None;
    f.check.path = None;
    f.check.history = None;
    let started = f.open().await.unwrap();
    assert!(std::path::Path::new(&started.path).is_file());
    assert!(!started.native_id.is_empty());
    assert_eq!(f.calls("thread/start").len(), 1);
    assert!(f.calls("thread/resume").is_empty());
    assert!(f.calls("turn/start").is_empty());
    started.opened.live.close().await.unwrap();
    f.check.reopen = true;
    f.check.path = Some(started.path);
    f.check.commitment = Some(started.commitment);
    // A missing native ID must not convert a reopen into another fresh start.
    assert!(f.open().await.is_err());
    f.spec.resume = Some(started.native_id);
    f.open().await.unwrap().opened.live.close().await.unwrap();
    assert_eq!(f.calls("thread/start").len(), 1);
    assert_eq!(f.calls("thread/resume").len(), 1);
    assert!(f.calls("turn/start").is_empty());
}

#[tokio::test]
async fn direct_image_rejections_leave_strict_history_usable() {
    let f = Fixture::new();
    f.seed(|_| {});
    let mut session = f.open().await.unwrap();
    let live = &mut session.opened.live;
    let image = Input::text("private").with_image(ImageInput::base64("image/png", "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYPgPAAEDAQAIicLsAAAAAElFTkSuQmCC"));
    assert!(live.start(&image).await.is_err());
    f.no_prompt_or_fresh_thread();
    live.start(&Input::text("slow")).await.unwrap();
    assert!(live.steer(&image).await.is_err());
    assert!(f.calls("turn/steer").is_empty());
    live.steer(&Input::text("continue")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let DriverEvent::TurnEnded { status, .. } =
                session.opened.events.recv().await.unwrap()
            {
                assert_eq!(status, TurnStatus::Completed);
                break;
            }
        }
    })
    .await
    .unwrap();
    let updated = live
        .history_checkpoint(&session.commitment, TurnStatus::Completed)
        .await
        .unwrap();
    assert_eq!(updated.turn_count, 3);
    session.opened.live.close().await.unwrap();
}
