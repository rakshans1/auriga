//! Durable keyed import decisions, with a fake app-server paused at exact wire boundaries.
use auriga_core::{ManagerConfig, SessionManager};
use auriga_driver_codex::CodexDriver;
use auriga_protocol::{SessionState, rpc::*};
use serde_json::json;
use std::{fs, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    time::timeout,
};

const KEY: &str = "migration-one";

struct Case {
    dir: tempfile::TempDir,
    cfg: ManagerConfig,
    request: SessionImportParams,
}

impl Case {
    fn new() -> Self {
        // Keep the gate's Unix socket pathname short even on macOS CI.
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let root = dir.path().canonicalize().unwrap();
        let home = root.join(".codex");
        fs::create_dir_all(home.join("sessions")).unwrap();
        let path = home.join("sessions/rollout-test.jsonl");
        let id = "00000000-0000-7000-8000-000000000001";
        let meta = json!({"type":"session_meta","payload":{"id":id,"cwd":root}});
        fs::write(&path, format!("{meta}\n")).unwrap();
        let request = serde_json::from_value(json!({
            "migration_id":KEY, "provider":"codex", "account":"default",
            "native_id":id, "home":home, "cwd":root, "path":path, "model":"fake-model",
            "effort":"high", "expected_turn_count":1, "expected_last_turn_id":"first"
        }))
        .unwrap();
        fs::write(
            root.join("state"),
            json!({
                "thread":{"id":id,"cwd":root,"path":path,"status":{"type":"idle"},
                "turns":[{"id":"first","status":"completed","itemsView":"full","items":[
                    {"type":"userMessage","content":[{"type":"text","text":"example"}]},
                    {"type":"agentMessage","text":"ok"}]}]},
                "model":"fake-model","reasoningEffort":"high","cwd":root
            })
            .to_string(),
        )
        .unwrap();
        let mut cfg = ManagerConfig::new(root.join("data"));
        cfg.path = Some("/nonexistent".into());
        cfg.base_env = Some(vec![
            ("HOME".into(), root.display().to_string()),
            (
                "FAKE_CODEX_THREAD".into(),
                root.join("state").display().to_string(),
            ),
            (
                "FAKE_CODEX_LOG".into(),
                root.join("log").display().to_string(),
            ),
        ]);
        Self { dir, cfg, request }
    }

    async fn manager(&self) -> SessionManager {
        SessionManager::start(
            self.cfg.clone(),
            vec![Arc::new(CodexDriver::with_bin(env!(
                "CARGO_BIN_EXE_fake-codex"
            )))],
        )
        .await
        .unwrap()
    }

    fn check_wire(&self, opens: usize) {
        let log = fs::read_to_string(self.dir.path().join("log")).unwrap_or_default();
        assert_eq!(log.matches("\"spawn\":").count(), opens, "{log}");
        assert_eq!(log.matches("\"method\":\"thread/resume\"").count(), opens);
        assert!(!log.contains("thread/start") && !log.contains("turn/start"));
    }
}

fn unpublished(m: &SessionManager, status: ImportStatus) {
    let result = m.import_status(KEY).unwrap();
    assert_eq!(result.migration_id, KEY);
    assert_eq!(result.status, status);
    assert!(result.session.is_none());
    assert!(
        m.list_sessions(&Default::default())
            .unwrap()
            .sessions
            .is_empty()
    );
    assert_eq!(m.live_count(), 0);
}

async fn paused(gate: &UnixListener, method: &str) -> UnixStream {
    let (mut stream, _) = gate.accept().await.unwrap();
    let mut received = vec![0; method.len()];
    stream.read_exact(&mut received).await.unwrap();
    assert_eq!(received, method.as_bytes());
    stream
}

#[tokio::test]
async fn cancellation_stays_pending_until_the_paused_writer_detaches() {
    let mut c = Case::new();
    let socket = c.dir.path().join("gate");
    let gate = UnixListener::bind(&socket).unwrap();
    c.cfg
        .base_env
        .as_mut()
        .unwrap()
        .push(("FAKE_CODEX_GATE".into(), socket.display().to_string()));
    let m = c.manager().await;
    unpublished(&m, ImportStatus::Missing);
    let cancel = async {
        let mut resume = paused(&gate, "thread/resume").await;
        unpublished(&m, ImportStatus::Pending);
        // A second connection must see the durable reservation and respect the
        // first manager's worker lock while it requests cancellation.
        let observer = c.manager().await;
        unpublished(&observer, ImportStatus::Pending);
        assert!(observer.import_session(c.request.clone()).await.is_err());
        assert_eq!(
            observer.cancel_import(KEY).unwrap().status,
            ImportStatus::Pending
        );
        drop(observer);
        resume.write_all(&[1]).await.unwrap();

        let mut detach = paused(&gate, "thread/unsubscribe").await;
        unpublished(&m, ImportStatus::Pending);
        assert_eq!(m.cancel_import(KEY).unwrap().status, ImportStatus::Pending);
        detach.write_all(&[1]).await.unwrap();
    };
    let (result, ()) = timeout(Duration::from_secs(10), async {
        tokio::join!(m.import_session(c.request.clone()), cancel)
    })
    .await
    .unwrap();
    assert!(result.is_err());
    unpublished(&m, ImportStatus::Cancelled);
    m.shutdown().await;
    drop(m);
    drop(gate);
    let restarted = c.manager().await;
    unpublished(&restarted, ImportStatus::Cancelled);
    assert!(restarted.import_session(c.request.clone()).await.is_err());
    c.check_wire(1);
}

#[tokio::test]
async fn cancelling_a_missing_key_blocks_delayed_import_even_after_restart() {
    let mut c = Case::new();
    c.request.migration_id = None;
    c.request.labels.insert("migration".into(), KEY.into());
    let m = c.manager().await;
    unpublished(&m, ImportStatus::Missing);
    assert_eq!(
        m.cancel_import(KEY).unwrap().status,
        ImportStatus::Cancelled
    );
    unpublished(&m, ImportStatus::Cancelled);
    assert!(m.import_session(c.request.clone()).await.is_err());
    m.shutdown().await;
    drop(m);
    let restarted = c.manager().await;
    unpublished(&restarted, ImportStatus::Cancelled);
    assert_eq!(
        restarted.cancel_import(KEY).unwrap().status,
        ImportStatus::Cancelled
    );
    assert!(restarted.import_session(c.request.clone()).await.is_err());
    unpublished(&restarted, ImportStatus::Cancelled);
    c.check_wire(0);
}

#[tokio::test]
async fn committed_replay_never_reopens_a_closed_session_or_changes_the_binding() {
    let mut c = Case::new();
    c.request.labels.insert("migration".into(), KEY.into());
    let m = c.manager().await;
    let first = m.import_session(c.request.clone()).await.unwrap();
    assert!(first.turn.is_none());
    let id = first.session.id;
    for result in [m.import_status(KEY).unwrap(), m.cancel_import(KEY).unwrap()] {
        assert_eq!(result.status, ImportStatus::Committed);
        assert_eq!(result.session.unwrap().id, id);
    }
    let mut label_only = c.request.clone();
    label_only.migration_id = None;
    let replay = m.import_session(label_only).await.unwrap();
    assert_eq!(replay.session.id, id);
    assert!(replay.turn.is_none());
    m.close_session(&id).await.unwrap();
    let closed = m.import_session(c.request.clone()).await.unwrap().session;
    assert_eq!(closed.id, id);
    assert_eq!(closed.state, SessionState::Ended);
    m.shutdown().await;
    drop(m);

    let restarted = c.manager().await;
    let mut changed = c.request.clone();
    changed.expected_last_turn_id = "other".into();
    assert!(restarted.import_session(changed).await.is_err());
    let mut conflict = c.request.clone();
    conflict
        .labels
        .insert("migration".into(), "other-key".into());
    assert!(restarted.import_session(conflict).await.is_err());
    assert_eq!(
        restarted.import_status("other-key").unwrap().status,
        ImportStatus::Missing
    );
    let mut changed_policy = c.request.clone();
    changed_policy.policy.network = !changed_policy.policy.network;
    assert!(restarted.import_session(changed_policy).await.is_err());
    let status = restarted.import_status(KEY).unwrap();
    assert_eq!(status.status, ImportStatus::Committed);
    assert_eq!(status.session.unwrap().id, id);
    let mut id_only = c.request.clone();
    id_only.labels.remove("migration");
    let replay = restarted.import_session(id_only).await.unwrap().session;
    assert_eq!(replay.id, id);
    assert_eq!(replay.state, SessionState::Ended);
    assert!(!replay.live);
    c.check_wire(1);
}

#[tokio::test]
async fn keyed_validation_failure_is_durable_and_cannot_be_rebound() {
    let c = Case::new();
    let m = c.manager().await;
    let mut invalid = c.request.clone();
    invalid.expected_turn_count = 0;
    assert!(m.import_session(invalid.clone()).await.is_err());
    unpublished(&m, ImportStatus::Failed);
    m.shutdown().await;
    drop(m);
    let restarted = c.manager().await;
    unpublished(&restarted, ImportStatus::Failed);
    assert!(restarted.import_session(invalid).await.is_err());
    assert!(restarted.import_session(c.request.clone()).await.is_err());
    unpublished(&restarted, ImportStatus::Failed);
    c.check_wire(0);
}

#[tokio::test]
async fn idle_subscriber_does_not_pin_a_stopped_managers_thread() {
    let c = Case::new();
    let m = c.manager().await;
    let id = m
        .import_session(c.request.clone())
        .await
        .unwrap()
        .session
        .id;
    let (_, mut rx) = m
        .subscribe(
            EventFilter {
                sessions: vec![id.clone()],
                types: vec![],
            },
            None,
        )
        .unwrap();
    m.shutdown().await;
    drop(m);
    timeout(Duration::from_secs(5), async {
        while rx.recv().await.is_some() {}
    })
    .await
    .expect("subscriber retained the old manager");
    let restarted = c.manager().await;
    assert_eq!(
        restarted.close_session(&id).await.unwrap().state,
        SessionState::Ended
    );
    c.check_wire(1);
}
