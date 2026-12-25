//! The JSON-RPC surface with two clients on one socket.

use auriga_core::{ManagerConfig, SessionManager};
use auriga_daemon::client::{Client, ClientError};
use auriga_daemon::server::{Server, bind};
use auriga_driver_claude::ClaudeDriver;
use auriga_protocol::rpc::*;
use auriga_protocol::*;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

async fn next_event(rx: &mut tokio::sync::mpsc::UnboundedReceiver<EventNotification>) -> Event {
    tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("timed out")
        .expect("closed")
        .event
}

#[tokio::test]
async fn two_clients_share_sessions_and_replay() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ManagerConfig::new(dir.path().join("data"));
    cfg.path = Some("/nonexistent".into());
    cfg.base_env = Some(vec![]);
    let mgr = SessionManager::start(
        cfg,
        vec![Arc::new(ClaudeDriver::with_bin("/nonexistent/claude"))],
    )
    .await
    .unwrap();
    let sock = dir.path().join("s/aurigad.sock");
    let listener = bind(&sock).await.unwrap();
    let server = Server::new(mgr, Some(sock.clone()), dir.path().into());
    let s2 = server.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let (r, w) = stream.into_split();
            tokio::spawn(s2.clone().connection(r, w));
        }
    });
    // A second bind on a live socket is refused.
    assert!(bind(&sock).await.is_err());

    let mut a = Client::connect(&sock).await.unwrap();
    let mut a_events = a.take_events();
    let status: DaemonStatus = a.call("daemon.status", json!(null)).await.unwrap();
    assert_eq!(status.protocol, PROTOCOL_VERSION);

    let created: SessionCreateResult = a
        .call("session.create", json!({"provider": "claude", "cwd": dir.path(), "policy": {"mode": "ask"}, "labels": {"consumer": "test"}}))
        .await
        .unwrap();
    let id = created.session.id.clone();
    assert_eq!(created.session.state, SessionState::Idle);

    let sub: SubscribeResult = a
        .call(
            "events.subscribe",
            json!({"filter": {"sessions": [id]}, "after_cursor": 0}),
        )
        .await
        .unwrap();
    let first = next_event(&mut a_events).await;
    assert!(matches!(first.body, EventBody::SessionCreated { .. }));
    assert!(sub.cursor >= first.cursor);

    // The CLI is missing: the turn fails with not_installed, visible to subscribers.
    let turn: TurnStartResult = a
        .call(
            "turn.start",
            json!({"session": id, "input": {"text": "hi"}}),
        )
        .await
        .unwrap();
    let mut failure = None;
    while failure.is_none() {
        let e = next_event(&mut a_events).await;
        if let EventBody::TurnTerminal { failure: f, .. } = e.body {
            assert_eq!(e.turn.as_ref(), Some(&turn.turn));
            failure = f;
        }
    }
    assert_eq!(failure.unwrap().class, FailureClass::NotInstalled);

    // A second client replays the whole session from cursor 0, in seq order.
    let mut b = Client::connect(&sock).await.unwrap();
    let mut b_events = b.take_events();
    let _: SubscribeResult = b
        .call(
            "events.subscribe",
            json!({"filter": {"sessions": [id]}, "after_cursor": 0}),
        )
        .await
        .unwrap();
    let mut seqs = vec![];
    loop {
        let e = next_event(&mut b_events).await;
        seqs.push(e.seq);
        if matches!(
            e.body,
            EventBody::SessionState {
                state: SessionState::Idle,
                ..
            }
        ) {
            break;
        }
    }
    assert_eq!(seqs, (1..=seqs.len() as u64).collect::<Vec<_>>());

    let list: SessionListResult = b
        .call("session.list", json!({"labels": {"consumer": "test"}}))
        .await
        .unwrap();
    assert_eq!(list.sessions.len(), 1);
    assert_eq!(list.sessions[0].turns, 1);

    let read: EventsReadResult = b
        .call(
            "events.read",
            json!({"session": id, "after_seq": 1, "limit": 2}),
        )
        .await
        .unwrap();
    assert_eq!(read.events.len(), 2);
    assert!(read.more);

    let stale = b
        .call::<_, RespondResult>(
            "request.respond",
            json!({"request_id": "req_x", "decision": {"kind": "allow"}}),
        )
        .await;
    match stale {
        Err(ClientError::Rpc(e)) => {
            assert_eq!((e.code, e.reason()), (code::NOT_FOUND, Some("not_found")))
        }
        other => panic!("{other:?}"),
    }
    for (method, p) in [
        ("request.get", json!({"request_id": "req_x"})),
        (
            "session.configure",
            json!({"session": "ses_x", "effort": "low"}),
        ),
    ] {
        match b.call_value(method, p).await {
            Err(ClientError::Rpc(e)) => assert_eq!(e.code, code::NOT_FOUND, "{method}"),
            other => panic!("{other:?}"),
        }
    }
    match b.call_value("nope", json!({})).await {
        Err(ClientError::Rpc(e)) => assert_eq!(e.code, code::METHOD_NOT_FOUND),
        other => panic!("{other:?}"),
    }
    match b.call_value("turn.start", json!({"session": 3})).await {
        Err(ClientError::Rpc(e)) => assert_eq!(e.code, code::INVALID_PARAMS),
        other => panic!("{other:?}"),
    }
    let st: DaemonStatus = b.call("daemon.status", json!(null)).await.unwrap();
    assert_eq!(st.clients, 2);
}

#[tokio::test]
async fn strict_codex_capability_and_import_wire_are_explicit() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ManagerConfig::new(dir.path().join("data"));
    cfg.path = Some("/nonexistent".into());
    cfg.base_env = Some(vec![]);
    let driver = auriga_driver_codex::CodexDriver::with_bin("/nonexistent/codex");
    let mgr = SessionManager::start(cfg, vec![Arc::new(driver)])
        .await
        .unwrap();
    let server = Server::new(mgr, None, dir.path().into());
    let status = server.call("daemon.status", json!(null)).await.unwrap();
    assert_eq!(
        status["capabilities"],
        json!([
            "request.get.v1",
            "codex.strict_resume.v1",
            "codex.import_barrier.v1",
            "codex.history_commitment.v1",
            "codex.verified_interrupt.v1",
            "codex.read_only_adoption.v1"
        ])
    );
    let identity = json!({"provider":"codex","cwd":dir.path(),"model":"example","account":"default",
        "home":dir.path(),"native_id":"00000000-0000-7000-8000-000000000001","path":dir.path(),
        "expected_turn_count":1,"expected_last_turn_id":"turn-1","input":{"text":"never send"}});
    for method in ["session.create", "session.import"] {
        let e = server.call(method, identity.clone()).await.unwrap_err();
        assert_eq!(e.code, code::INVALID_PARAMS);
    }
    let sessions = server.call("session.list", json!({})).await.unwrap();
    assert_eq!(sessions["sessions"], json!([]));
}

#[tokio::test]
async fn missing_import_can_be_cancelled_before_delivery_on_the_wire() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = ManagerConfig::new(dir.path().join("data"));
    cfg.path = Some("/nonexistent".into());
    cfg.base_env = Some(vec![]);
    let mgr = SessionManager::start(cfg, vec![]).await.unwrap();
    let server = Server::new(mgr, None, dir.path().into());
    let key = json!({"migration_id":"operation-1"});
    for (method, status) in [
        ("session.import.status", "missing"),
        ("session.import.cancel", "cancelled"),
        ("session.import.status", "cancelled"),
    ] {
        assert_eq!(
            server.call(method, key.clone()).await.unwrap(),
            json!({"migration_id":"operation-1","status":status})
        );
    }
    for bad in [json!(""), json!("a/b"), json!(null), json!("x".repeat(129))] {
        assert_eq!(
            server
                .call("session.import.cancel", json!({"migration_id":bad}))
                .await
                .unwrap_err()
                .code,
            code::INVALID_PARAMS
        );
    }
    let delayed = json!({"migration_id":"operation-1","provider":"codex","cwd":dir.path(),"home":dir.path(),
        "account":"default","model":"example","native_id":"example","path":dir.path(),"expected_turn_count":1,
        "expected_last_turn_id":"first"});
    assert_eq!(
        server
            .call("session.import", delayed)
            .await
            .unwrap_err()
            .code,
        code::INVALID_STATE
    );
}
