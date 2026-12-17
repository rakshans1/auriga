//! Compare the source rollout, effective app-server permissions and outgoing requests
//! independently. The fake's replies are fixtures, never echoes of the requested policy.
use auriga_core::{ManagerConfig, SessionManager};
use auriga_driver_codex::CodexDriver;
use auriga_protocol::{rpc::*, *};
use serde_json::{Value, json};
use std::{fs, sync::Arc, time::Duration};

const THREAD: &str = "00000000-0000-7000-8000-000000000001";
const FIRST: &str = "00000000-0000-7000-8000-000000000002";

struct Case {
    dir: tempfile::TempDir,
    cfg: ManagerConfig,
    request: SessionImportParams,
}

impl Case {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let home = root.join(".codex");
        fs::create_dir_all(home.join("sessions")).unwrap();
        let path = home.join(format!("sessions/rollout-{THREAD}.jsonl"));
        let request = serde_json::from_value(json!({
            "provider":"codex","account":"default","home":home,"cwd":root,"path":path,
            "native_id":THREAD,"model":"fake-model","effort":"high",
            "expected_turn_count":1,"expected_last_turn_id":FIRST,
            "source_policy":"read_only_on_request","policy":{"mode":"ask","network":false}
        }))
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

    fn persist_contexts(&mut self) {
        self.cfg
            .base_env
            .as_mut()
            .unwrap()
            .push(("FAKE_CODEX_READ_ONLY".into(), "1".into()));
    }

    fn rollout(&self, edit: impl FnOnce(&mut Value)) {
        let meta = json!({"type":"session_meta","payload":{"id":THREAD,"cwd":self.request.cwd}});
        let mut context = json!({
            "type":"turn_context","payload":{
                "turn_id":FIRST,"cwd":self.request.cwd,"model":"fake-model","effort":"high",
                "approval_policy":"on-request","approvals_reviewer":"user",
                "sandbox_policy":{"type":"read-only","network_access":false}
            }
        });
        edit(&mut context["payload"]);
        let event = |payload: Value| json!({"type":"event_msg", "payload":payload});
        let rows = [
            meta,
            event(json!({"type":"task_started","turn_id":FIRST})),
            context,
            event(json!({"type":"user_message","message":"previous"})),
            event(json!({"type":"agent_message","message":"ok"})),
            event(json!({"type":"task_complete","turn_id":FIRST,"last_agent_message":"ok"})),
        ];
        let rollout: String = rows.into_iter().map(|row| format!("{row}\n")).collect();
        fs::write(&self.request.path, rollout).unwrap();
    }

    fn reply(&self, edit: impl FnOnce(&mut Value)) {
        let mut reply = json!({
            "thread":{"id":THREAD,"cwd":self.request.cwd,"path":self.request.path,
                "status":{"type":"idle"},"turns":[{"id":FIRST,"status":"completed",
                    "itemsView":"full","items":[
                    {"type":"userMessage","content":[{"type":"text","text":"previous"}]},
                    {"type":"agentMessage","text":"ok"}]}]},
            "model":"fake-model","reasoningEffort":"high","cwd":self.request.cwd,
            "sandbox":{"type":"readOnly","networkAccess":false},
            "approvalPolicy":"on-request","approvalsReviewer":"user"
        });
        edit(&mut reply);
        fs::write(self.dir.path().join("state"), reply.to_string()).unwrap();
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

    fn calls(&self, method: &str) -> Vec<Value> {
        fs::read_to_string(self.dir.path().join("log"))
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|v| v["method"] == method)
            .map(|v| v["params"].clone())
            .collect()
    }
}

fn permissions(p: &Value, turn: bool) {
    assert_eq!(p["approvalPolicy"], "on-request");
    assert_eq!(p["approvalsReviewer"], "user");
    if turn {
        assert_eq!(p["sandboxPolicy"]["type"], "readOnly");
        assert_eq!(p["sandboxPolicy"]["networkAccess"], false);
    } else {
        assert_eq!(p["sandbox"], "read-only");
    }
}

async fn prompt(m: &SessionManager, id: &SessionId, text: &str) -> TurnStatus {
    let (_, mut rx) = m
        .subscribe(
            EventFilter {
                sessions: vec![id.clone()],
                types: vec![],
            },
            None,
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        let turn = m.start_turn(id, Input::text(text)).await.unwrap().turn;
        while let Some(event) = rx.recv().await {
            if event.turn.as_ref() == Some(&turn)
                && let EventBody::TurnTerminal {
                    status, failure, ..
                } = event.body
            {
                if let Some(f) = failure {
                    assert_eq!(f.class, FailureClass::ResumeLost, "{f:?}");
                }
                return status;
            }
        }
        panic!("event stream closed")
    })
    .await
    .unwrap()
}

// Drop the previous daemon's event and subscription tasks as well as its manager.
fn daemon<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

#[test]
fn imported_permissions_survive_restart_after_a_prompt() {
    let mut c = Case::new();
    c.persist_contexts();
    c.rollout(|_| {});
    c.reply(|_| {});
    let id = daemon(async {
        let m = c.manager().await;
        let imported = m.import_session(c.request.clone()).await.unwrap();
        assert!(imported.turn.is_none());
        let id = imported.session.id;
        assert!(c.calls("turn/start").is_empty());
        assert_eq!(prompt(&m, &id, "first").await, TurnStatus::Completed);
        m.shutdown().await;
        id
    });
    daemon(async {
        let restarted = c.manager().await;
        let info = restarted.get_session(&id).unwrap().session;
        assert_eq!(
            info.source_policy,
            Some(CodexSourcePolicy::ReadOnlyOnRequest)
        );
        assert_eq!(prompt(&restarted, &id, "next").await, TurnStatus::Completed);
        restarted.shutdown().await;
    });
    let resumes = c.calls("thread/resume");
    assert_eq!(resumes.len(), 2);
    for p in resumes {
        assert_eq!(p["threadId"], THREAD);
        permissions(&p, false);
    }
    assert!(c.calls("thread/start").is_empty());
    let starts = c.calls("turn/start");
    assert_eq!(starts.len(), 2);
    for (p, text) in starts.into_iter().zip(["first", "next"]) {
        assert_eq!(p["threadId"], THREAD);
        assert_eq!(p["input"][0]["text"], text);
        permissions(&p, true);
    }
}

#[tokio::test]
async fn missing_or_weaker_effective_permissions_block_import() {
    for (key, value) in [
        ("sandbox", None),
        (
            "sandbox",
            Some(json!({"type":"workspaceWrite","networkAccess":false})),
        ),
        ("sandbox", Some(json!({"type":"readOnly"}))),
        (
            "sandbox",
            Some(json!({"type":"readOnly","networkAccess":true})),
        ),
        (
            "sandbox",
            Some(json!({"type":"readOnly","networkAccess":false,"writableRoots":["/tmp"]})),
        ),
        ("permissionProfile", Some(json!({"name":"other"}))),
        ("approvalPolicy", None),
        ("approvalPolicy", Some(json!("never"))),
        ("approvalsReviewer", None),
        ("approvalsReviewer", Some(json!("guardian_subagent"))),
    ] {
        let c = Case::new();
        c.rollout(|_| {});
        c.reply(|r| {
            if let Some(v) = value {
                r[key] = v
            } else {
                r.as_object_mut().unwrap().remove(key);
            }
        });
        let m = c.manager().await;
        assert!(m.import_session(c.request.clone()).await.is_err(), "{key}");
        assert_eq!(c.calls("thread/resume").len(), 1, "{key}");
        assert!(c.calls("thread/start").is_empty() && c.calls("turn/start").is_empty());
        assert!(
            m.list_sessions(&Default::default())
                .unwrap()
                .sessions
                .is_empty()
        );
    }
}

#[tokio::test]
async fn changed_effective_permissions_after_restart_block_the_prompt() {
    let c = Case::new();
    c.rollout(|_| {});
    c.reply(|_| {});
    let m = c.manager().await;
    let id = m
        .import_session(c.request.clone())
        .await
        .unwrap()
        .session
        .id;
    m.shutdown().await;
    drop(m);
    c.reply(|r| r["sandbox"]["networkAccess"] = json!(true));
    let restarted = c.manager().await;
    assert_eq!(prompt(&restarted, &id, "next").await, TurnStatus::Failed);
    assert_eq!(c.calls("thread/resume").len(), 2);
    assert!(c.calls("thread/start").is_empty() && c.calls("turn/start").is_empty());
}

#[tokio::test]
async fn stale_or_incompatible_source_context_fails_before_resume() {
    for (pointer, value) in [
        ("/turn_id", json!("stale")),
        ("/approval_policy", json!("never")),
        ("/approvals_reviewer", json!("guardian_subagent")),
        ("/sandbox_policy/type", json!("workspace-write")),
        ("/sandbox_policy/network_access", json!(true)),
    ] {
        let c = Case::new();
        c.rollout(|p| *p.pointer_mut(pointer).unwrap() = value);
        c.reply(|_| {});
        let m = c.manager().await;
        assert!(
            m.import_session(c.request.clone()).await.is_err(),
            "{pointer}"
        );
        assert!(c.calls("thread/resume").is_empty(), "{pointer}");
        assert!(c.calls("thread/start").is_empty() && c.calls("turn/start").is_empty());
    }
}

#[tokio::test]
async fn conflicting_manager_policy_fails_before_opening_codex() {
    let c = Case::new();
    c.rollout(|_| {});
    c.reply(|_| {});
    let m = c.manager().await;
    for setting in ["mode", "network", "allow_dirs", "allow_api_keys"] {
        let mut p = c.request.clone();
        match setting {
            "mode" => p.policy.mode = PolicyMode::Full,
            "network" => p.policy.network = true,
            "allow_dirs" => p.policy.allow_dirs.push(c.request.cwd.clone()),
            _ => p.policy.allow_api_keys = true,
        }
        assert!(m.import_session(p).await.is_err(), "{setting}");
    }
    assert!(!c.dir.path().join("log").exists());
}

#[tokio::test]
async fn fresh_strict_threads_also_enforce_read_only_permissions() {
    for confirmed in [false, true] {
        let mut c = Case::new();
        if confirmed {
            c.persist_contexts();
        }
        let p = serde_json::from_value(json!({
            "provider":"codex","strict_resume":true,"cwd":c.request.cwd,
            "source_policy":"read_only_on_request","policy":{"mode":"ask","network":false}
        }))
        .unwrap();
        let m = c.manager().await;
        let result = m.create_session(p).await;
        let starts = c.calls("thread/start");
        assert_eq!(starts.len(), 1);
        permissions(&starts[0], false);
        if confirmed {
            let id = result.unwrap().session.id;
            assert_eq!(prompt(&m, &id, "first").await, TurnStatus::Completed);
            let turns = c.calls("turn/start");
            assert_eq!(turns.len(), 1);
            permissions(&turns[0], true);
        } else {
            assert!(result.is_err());
            assert!(c.calls("turn/start").is_empty());
        }
        m.shutdown().await;
    }
}

// Run the same cold send from a new daemon after each mutation, so that an
// explicit no-turn verification failure cannot mask a missing send-time check.
#[test]
fn cold_history_rejects_same_id_replacements_and_lost_tails_before_sending() {
    for mutation in [
        "source prompt",
        "source reply",
        "appended prompt",
        "appended reply",
        "provider tail",
        "both tails",
        "rollout only",
        "resume reply",
    ] {
        let mut c = Case::new();
        c.persist_contexts();
        c.rollout(|_| {});
        c.reply(|_| {});
        let initial_rollout = fs::read(&c.request.path).unwrap();
        let (id, checkpoint) = daemon(async {
            let m = c.manager().await;
            let s = m.import_session(c.request.clone()).await.unwrap().session;
            let original = s.history_commitment.unwrap();
            assert_eq!(original.turn_count, 1);
            assert!(!original.pending);
            assert_eq!(prompt(&m, &s.id, "follow-up").await, TurnStatus::Completed);
            let checkpoint = m
                .get_session(&s.id)
                .unwrap()
                .session
                .history_commitment
                .unwrap();
            assert_eq!(checkpoint.turn_count, 2);
            assert!(!checkpoint.pending);
            assert_ne!(checkpoint.sha256, original.sha256);
            assert!(checkpoint.rollout_bytes > original.rollout_bytes);
            assert_ne!(checkpoint.rollout_sha256, original.rollout_sha256);
            m.shutdown().await;
            (s.id, checkpoint)
        });
        let state = c.dir.path().join("state");
        let mut saved: Value = serde_json::from_slice(&fs::read(&state).unwrap()).unwrap();
        let turns = &mut saved["thread"]["turns"];
        match mutation {
            "source prompt" => turns[0]["items"][0]["content"][0]["text"] = json!("altered"),
            "source reply" => turns[0]["items"][1]["text"] = json!("altered"),
            "appended prompt" => turns[1]["items"][0]["content"][0]["text"] = json!("altered"),
            "appended reply" => turns[1]["items"][1]["text"] = json!("altered"),
            "provider tail" | "both tails" => {
                turns.as_array_mut().unwrap().pop();
                if mutation == "both tails" {
                    fs::write(&c.request.path, initial_rollout).unwrap();
                }
            }
            "rollout only" => {
                // Preserve byte length, metadata, task IDs and the entire provider response.
                let before = fs::read_to_string(&c.request.path).unwrap();
                let after = before.replace("echo: follow-up", "echo: corrupted");
                assert_ne!(before, after);
                assert_eq!(before.len(), after.len());
                fs::write(&c.request.path, after).unwrap();
            }
            "resume reply" => {
                let mut resume = saved.clone();
                resume["thread"]["turns"][1]["items"][1]["text"] = json!("altered");
                saved["resume"] = resume;
            }
            _ => unreachable!(),
        }
        fs::write(state, saved.to_string()).unwrap();
        daemon(async {
            let m = c.manager().await;
            assert!(m.verify_session(&id).await.is_err(), "{mutation}");
            assert_eq!(
                m.get_session(&id)
                    .unwrap()
                    .session
                    .history_commitment
                    .as_ref(),
                Some(&checkpoint)
            );
            m.shutdown().await;
        });
        daemon(async {
            let m = c.manager().await;
            assert_eq!(
                prompt(&m, &id, "must never send").await,
                TurnStatus::Failed,
                "{mutation}"
            );
            m.shutdown().await;
        });
        assert_eq!(c.calls("turn/start").len(), 1, "{mutation}");
        assert!(c.calls("thread/start").is_empty());
        assert!(c.calls("turn/steer").is_empty());
    }
}

#[test]
fn fresh_history_can_be_verified_after_restart_without_a_prompt() {
    let mut c = Case::new();
    c.persist_contexts();
    let (id, commitment) = daemon(async {
        let m = c.manager().await;
        let request = serde_json::from_value(json!({
            "provider":"codex","strict_resume":true,"cwd":c.request.cwd,
            "source_policy":"read_only_on_request","policy":{"mode":"ask","network":false}
        }))
        .unwrap();
        let s = m.create_session(request).await.unwrap().session;
        assert_eq!(s.history_commitment.unwrap().turn_count, 0);
        assert_eq!(prompt(&m, &s.id, "new thread").await, TurnStatus::Completed);
        let commitment = m
            .get_session(&s.id)
            .unwrap()
            .session
            .history_commitment
            .unwrap();
        assert_eq!(commitment.turn_count, 1);
        m.shutdown().await;
        (s.id, commitment)
    });
    daemon(async {
        let m = c.manager().await;
        let verified = m.verify_session(&id).await.unwrap();
        assert_eq!(verified.history_commitment, Some(commitment));
        m.shutdown().await;
    });
    assert_eq!(c.calls("thread/start").len(), 1);
    assert_eq!(c.calls("turn/start").len(), 1);
    assert_eq!(c.calls("thread/resume").len(), 1);
}

#[test]
fn unconfirmed_completion_fences_the_next_cold_open() {
    let mut c = Case::new();
    c.persist_contexts();
    c.rollout(|_| {});
    c.reply(|_| {});
    c.cfg
        .base_env
        .as_mut()
        .unwrap()
        .push(("FAKE_CODEX_CORRUPT_REPLY".into(), "1".into()));
    let id = daemon(async {
        let m = c.manager().await;
        let s = m.import_session(c.request.clone()).await.unwrap().session;
        assert_eq!(prompt(&m, &s.id, "fresh input").await, TurnStatus::Failed);
        m.shutdown().await;
        s.id
    });
    // Restore *both* native artifacts to the exact pre-send prefix. Only the
    // durable pending flag can distinguish this state from a clean restart.
    c.rollout(|_| {});
    c.reply(|_| {});
    daemon(async {
        let m = c.manager().await;
        let evidence = m
            .get_session(&id)
            .unwrap()
            .session
            .history_commitment
            .unwrap();
        assert!(evidence.pending);
        assert_eq!(evidence.turn_count, 1);
        assert!(m.verify_session(&id).await.is_err());
        assert!(
            m.start_turn(&id, Input::text("must never retry"))
                .await
                .is_err()
        );
        assert!(m.steer(&id, Input::text("must never steer")).await.is_err());
        assert_eq!(c.calls("thread/resume").len(), 1);
        assert!(c.calls("turn/steer").is_empty());
        m.shutdown().await;
    });
    assert_eq!(c.calls("turn/start").len(), 1);
}

#[tokio::test]
async fn warm_writer_rechecks_provider_history_before_sending() {
    let c = Case::new();
    c.rollout(|_| {});
    c.reply(|_| {});
    let m = c.manager().await;
    let s = m.import_session(c.request.clone()).await.unwrap().session;
    assert!(s.live);
    c.reply(|r| r["thread"]["turns"][0]["items"][1]["text"] = json!("substituted"));
    assert_eq!(
        prompt(&m, &s.id, "must never send").await,
        TurnStatus::Failed
    );
    assert!(c.calls("turn/start").is_empty());
    m.shutdown().await;
}

#[path = "source_policy/controls.rs"]
mod controls;
