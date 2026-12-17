//! Exercise the durable manager boundary using only an isolated fake app-server.
use auriga_core::{ManagerConfig, SessionManager};
use auriga_driver_codex::CodexDriver;
use auriga_protocol::{rpc::*, *};
use serde_json::json;
use std::{fs, path::PathBuf, sync::Arc, time::Duration};

struct Case {
    _dir: tempfile::TempDir,
    root: PathBuf,
    import: SessionImportParams,
}

impl Case {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let home = root.join(".codex");
        fs::create_dir_all(home.join("sessions")).unwrap();
        let path = home.join("sessions/rollout-example.jsonl");
        let id = "00000000-0000-7000-8000-000000000001";
        let meta = json!({"type":"session_meta","payload":{"id":id,"cwd":root}});
        fs::write(&path, format!("{meta}\n")).unwrap();
        let import = serde_json::from_value(json!({
            "provider":"codex","account":"default","home":home,"cwd":root,"path":path,
            "native_id":id,"model":"fake-model","effort":"high",
            "expected_turn_count":1,"expected_last_turn_id":"first","labels":{"operation":"test"}
        }))
        .unwrap();
        fs::write(
            root.join("state"),
            json!({
                "thread":{"id":id,"cwd":root,"path":path,"status":{"type":"idle"},
                "turns":[{"id":"first","status":"completed","itemsView":"full","items":[
                    {"type":"userMessage","content":[{"type":"text","text":"previous"}]},
                    {"type":"agentMessage","text":"example"}]}]},
                "model":"fake-model","reasoningEffort":"high","cwd":root
            })
            .to_string(),
        )
        .unwrap();
        Self {
            _dir: dir,
            root,
            import,
        }
    }

    async fn manager(&self, data: &str, flag: &str) -> SessionManager {
        let mut cfg = ManagerConfig::new(self.root.join(data));
        cfg.path = Some("/nonexistent".into());
        cfg.idle_timeout = Duration::from_millis(300);
        cfg.base_env = Some(vec![
            ("HOME".into(), self.root.display().to_string()),
            (
                "FAKE_CODEX_THREAD".into(),
                self.root.join("state").display().to_string(),
            ),
            (
                "FAKE_CODEX_LOG".into(),
                self.root.join("log").display().to_string(),
            ),
            (flag.into(), "1".into()),
        ]);
        SessionManager::start(
            cfg,
            vec![Arc::new(CodexDriver::with_bin(env!(
                "CARGO_BIN_EXE_fake-codex"
            )))],
        )
        .await
        .unwrap()
    }

    fn log(&self) -> String {
        fs::read_to_string(self.root.join("log")).unwrap_or_default()
    }
}

async fn wait_for(
    m: &SessionManager,
    id: &SessionId,
    pred: impl Fn(&EventBody) -> bool,
) -> EventBody {
    let (_, mut events) = m
        .subscribe(
            EventFilter {
                sessions: vec![id.clone()],
                types: vec![],
            },
            Some(0),
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(event) = events.recv().await {
            if pred(&event.body) {
                return event.body;
            }
        }
        panic!("event stream closed")
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn import_is_exclusive_and_close_is_final() {
    let c = Case::new();
    let m = c.manager("data", "TEST").await;
    let (a, b) = tokio::join!(
        m.import_session(c.import.clone()),
        m.import_session(c.import.clone())
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let result = a.or(b).unwrap();
    assert!(result.turn.is_none());
    let s = result.session;
    assert!(s.strict_resume && s.live);
    assert_eq!((s.state, s.turns), (SessionState::Idle, 0));
    assert_eq!(s.native_id.as_ref(), Some(&c.import.native_id));
    assert_eq!(s.path.as_ref(), Some(&c.import.path));
    let filter = SessionListParams {
        labels: c.import.labels.clone(),
        ..Default::default()
    };
    assert_eq!(
        m.list_sessions(&filter).unwrap().sessions,
        std::slice::from_ref(&s)
    );
    let other = c.manager("other", "TEST").await;
    assert!(other.import_session(c.import.clone()).await.is_err());
    assert_eq!(c.log().matches("\"method\":\"thread/resume\"").count(), 1);
    assert!(!c.log().contains("turn/start"));
    let closed = m.close_session(&s.id).await.unwrap();
    assert!(!closed.live && closed.state == SessionState::Ended);
    assert!(m.resume_session(&s.id).is_err());
    assert!(m.start_turn(&s.id, Input::text("stale")).await.is_err());
    let next = m.import_session(c.import.clone()).await.unwrap().session;
    assert_ne!(next.id, s.id);
    m.close_session(&next.id).await.unwrap();
    assert!(!c.log().contains("thread/start"));
}

#[tokio::test]
async fn import_rejects_stale_identity_without_publishing() {
    let c = Case::new();
    let m = c.manager("data", "TEST").await;
    for (key, value) in [
        ("provider", "claude"),
        ("account", "unknown"),
        ("home", &c.import.cwd),
        ("cwd", &c.import.home),
        ("native_id", "bad"),
        ("expected_last_turn_id", "stale"),
        ("model", "other"),
        ("effort", "low"),
    ] {
        let mut p = serde_json::to_value(&c.import).unwrap();
        p[key] = json!(value);
        assert!(
            m.import_session(serde_json::from_value(p).unwrap())
                .await
                .is_err(),
            "{key}"
        );
    }
    assert!(
        m.list_sessions(&Default::default())
            .unwrap()
            .sessions
            .is_empty()
    );
    assert!(!c.log().contains("turn/start") && !c.log().contains("thread/start"));
}

#[tokio::test]
async fn imported_history_survives_idle_then_restart_without_fallback() {
    let c = Case::new();
    let m = c.manager("data", "TEST").await;
    let id = m.import_session(c.import.clone()).await.unwrap().session.id;
    wait_for(
        &m,
        &id,
        |e| matches!(e,EventBody::SessionNotice{code,..} if code=="idle_stopped"),
    )
    .await;
    assert!(m.import_session(c.import.clone()).await.is_err());
    m.start_turn(&id, Input::text("only once")).await.unwrap();
    wait_for(&m, &id, |e| {
        matches!(
            e,
            EventBody::TurnTerminal {
                status: TurnStatus::Completed,
                ..
            }
        )
    })
    .await;
    m.shutdown().await;
    drop(m);
    let restarted = c.manager("data", "FAKE_CODEX_LOSE_RESUME").await;
    let info = restarted.get_session(&id).unwrap().session;
    assert!(info.strict_resume);
    assert_eq!(info.expected_last_turn_id.as_deref(), Some("first"));
    assert!(restarted.import_session(c.import.clone()).await.is_err());
    lost(&restarted, &id).await;
    let log = c.log();
    assert_eq!(log.matches("only once").count(), 1);
    assert_eq!(log.matches("\"method\":\"turn/start\"").count(), 1);
    assert!(!log.contains("thread/start"));
    assert_eq!(
        restarted.get_session(&id).unwrap().session.native_id,
        info.native_id
    );
}

async fn lost(m: &SessionManager, id: &SessionId) {
    let turn = m
        .start_turn(id, Input::text("must not send"))
        .await
        .unwrap()
        .turn;
    let events = m
        .read_events(&EventsReadParams {
            session: id.clone(),
            after_seq: 0,
            limit: None,
        })
        .unwrap()
        .events;
    assert!(events.iter().any(|e| e.turn.as_ref()==Some(&turn) && matches!(&e.body,EventBody::TurnTerminal{status:TurnStatus::Failed,failure:Some(f),..} if f.class==FailureClass::ResumeLost)),"{events:?}");
    assert!(
        !events
            .iter()
            .any(|e| matches!(&e.body,EventBody::SessionNotice{code,..} if code=="resume_lost"))
    );
}

#[tokio::test]
async fn fresh_strict_session_never_starts_twice() {
    let c = Case::new();
    fs::remove_file(c.root.join("state")).unwrap();
    let m = c.manager("data", "FAKE_CODEX_LOSE_RESUME").await;
    let p=serde_json::from_value(json!({"provider":"codex","cwd":c.root,"strict_resume":true,"input":{"text":"first prompt"}})).unwrap();
    let id = m.create_session(p).await.unwrap().session.id;
    wait_for(
        &m,
        &id,
        |e| matches!(e,EventBody::SessionNotice{code,..} if code=="idle_stopped"),
    )
    .await;
    lost(&m, &id).await;
    assert_eq!(c.log().matches("\"method\":\"thread/start\"").count(), 1);
    assert_eq!(c.log().matches("\"method\":\"turn/start\"").count(), 1);
}

#[tokio::test]
async fn failed_detach_keeps_ownership() {
    let c = Case::new();
    let m = c.manager("data", "FAKE_CODEX_FAIL_UNSUBSCRIBE").await;
    let id = m.import_session(c.import.clone()).await.unwrap().session.id;
    assert!(m.close_session(&id).await.is_err());
    assert!(m.close_session(&id).await.is_err());
    assert!(m.import_session(c.import.clone()).await.is_err());
    assert_ne!(
        m.get_session(&id).unwrap().session.state,
        SessionState::Ended
    );
}

#[tokio::test]
async fn redirecting_a_named_account_blocks_even_a_live_turn() {
    let mut c = Case::new();
    let m = c.manager("data", "TEST").await;
    c.import.account = "example".into();
    let account = AccountsAddParams {
        provider: "codex".into(),
        id: c.import.account.clone(),
        dir: c.import.home.clone(),
    };
    m.add_account(account.clone()).unwrap();
    let s = m.import_session(c.import.clone()).await.unwrap().session;
    assert!(s.live);
    m.add_account(AccountsAddParams {
        dir: c.import.cwd.clone(),
        ..account
    })
    .unwrap();
    lost(&m, &s.id).await;
    assert!(!c.log().contains("turn/start"));
    m.close_session(&s.id).await.unwrap();
}

#[tokio::test]
async fn pending_strict_send_allows_only_the_current_approval_exchange() {
    let c = Case::new();
    let m = c.manager("data", "TEST").await;
    let s = m.import_session(c.import.clone()).await.unwrap().session;
    let id = &s.id;
    let mut expected = s.history_commitment.unwrap();
    assert!(!expected.pending);
    m.start_turn(id, Input::text("write file")).await.unwrap();
    let EventBody::ItemStarted { item } = wait_for(&m, id, |e| {
        matches!(e, EventBody::ItemStarted { item } if matches!(&item.body, ItemBody::Request(r) if r.state == RequestState::Pending))
    }).await else { unreachable!() };
    let ItemBody::Request(request) = item.body else {
        unreachable!()
    };
    assert!(matches!(request.ask, Ask::Approval(_)));
    let busy = m.get_session(id).unwrap().session;
    assert_eq!(busy.state, SessionState::NeedsYou);
    expected.pending = true;
    assert_eq!(busy.history_commitment, Some(expected));
    assert!(m.verify_session(id).await.is_err());
    assert!(
        m.start_turn(id, Input::text("must not queue"))
            .await
            .is_err()
    );
    assert!(m.steer(id, Input::text("must not steer")).await.is_err());
    m.respond(&request.request_id, Decision::Deny { message: None }, None)
        .await
        .unwrap();
    let terminal = wait_for(&m, id, |e| matches!(e, EventBody::TurnTerminal { .. })).await;
    assert!(
        matches!(
            terminal,
            EventBody::TurnTerminal {
                status: TurnStatus::Completed,
                ..
            }
        ),
        "{terminal:?}"
    );
    let committed = m
        .get_session(id)
        .unwrap()
        .session
        .history_commitment
        .unwrap();
    assert!(!committed.pending);
    assert_eq!(committed.turn_count, 2);
    let state: serde_json::Value =
        serde_json::from_slice(&fs::read(c.root.join("state")).unwrap()).unwrap();
    assert_eq!(state["thread"]["turns"][1]["items"][1]["text"], "refused");
    assert!(!c.root.join("hello.txt").exists());
    assert_eq!(c.log().matches("\"method\":\"turn/start\"").count(), 1);
    assert!(!c.log().contains("turn/steer"));
    m.shutdown().await;
}
