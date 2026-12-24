//! A strict control request must target the active Auriga and native turn.
//! A successful acknowledgment alone cannot retire the pending checkpoint.
use super::*;
use tokio::{sync::mpsc::Receiver, time::timeout};

fn fixture() -> Case {
    let mut c = Case::new();
    c.persist_contexts();
    c.rollout(|_| {});
    c.reply(|_| {});
    c
}

fn saved_turns(c: &Case) -> Vec<Value> {
    let state: Value =
        serde_json::from_slice(&fs::read(c.dir.path().join("state")).unwrap()).unwrap();
    state["thread"]["turns"].as_array().unwrap().clone()
}

async fn active(m: &SessionManager, id: &SessionId) -> (TurnId, Receiver<Event>) {
    let (_, mut rx) = m
        .subscribe(
            EventFilter {
                sessions: vec![id.clone()],
                types: vec![],
            },
            None,
        )
        .unwrap();
    let turn = m.start_turn(id, Input::text("slow")).await.unwrap().turn;
    timeout(Duration::from_secs(5), async {
        while let Some(e) = rx.recv().await {
            if e.turn.as_ref() == Some(&turn) && matches!(e.body, EventBody::ItemDelta { .. }) {
                return;
            }
        }
        panic!("stream ended before first delta");
    })
    .await
    .unwrap();
    (turn, rx)
}

async fn terminal(mut rx: Receiver<Event>, turn: &TurnId) -> TurnStatus {
    timeout(Duration::from_secs(10), async {
        while let Some(e) = rx.recv().await {
            if e.turn.as_ref() == Some(turn)
                && let EventBody::TurnTerminal { status, .. } = e.body
            {
                return status;
            }
        }
        panic!("stream ended without terminal");
    })
    .await
    .unwrap()
}

#[test]
fn steer_requires_the_active_turn_and_commits_both_inputs_once() {
    let c = fixture();
    let (id, turn) = daemon(async {
        let m = c.manager().await;
        let id = m
            .import_session(c.request.clone())
            .await
            .unwrap()
            .session
            .id;
        let image = Input::text("private").with_image(ImageInput::base64("image/png", "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYPgPAAEDAQAIicLsAAAAAElFTkSuQmCC"));
        let cursor = m.cursor();
        assert!(m.start_turn(&id, image.clone()).await.is_err());
        assert_eq!(m.cursor(), cursor);
        assert!(c.calls("turn/start").is_empty());
        let (turn, rx) = active(&m, &id).await;
        assert!(m.steer_turn(&id, image, &turn).await.is_err());
        assert_eq!(
            m.get_session(&id).unwrap().session.active_turn_id.as_ref(),
            Some(&turn)
        );
        let stale = TurnId::from("other");
        assert!(m.steer(&id, Input::text("unbound")).await.is_err());
        assert!(
            m.steer_turn(&id, Input::text("stale"), &stale)
                .await
                .is_err()
        );
        assert!(m.interrupt_turn(&id, &stale).await.is_err());
        assert!(c.calls("turn/steer").is_empty() && c.calls("turn/interrupt").is_empty());
        let result = m
            .steer_turn(&id, Input::text("green"), &turn)
            .await
            .unwrap();
        assert_eq!(result.turn, turn);
        assert_eq!(terminal(rx, &turn).await, TurnStatus::Completed);
        let turns = saved_turns(&c);
        assert_eq!(turns.len(), 2);
        let steers = c.calls("turn/steer");
        assert_eq!(steers.len(), 1);
        assert_eq!(steers[0]["threadId"], THREAD);
        assert_eq!(steers[0]["expectedTurnId"], turns[1]["id"]);
        let items = &turns[1]["items"];
        assert_eq!(items[0]["content"][0]["text"], "slow");
        assert_eq!(items[1]["content"][0]["text"], "green");
        assert_eq!(items[2]["text"], "steered: green");
        m.shutdown().await;
        (id, turn)
    });
    daemon(async {
        let m = c.manager().await;
        let info = m.verify_session(&id).await.unwrap();
        let checkpoint = info.history_commitment.unwrap();
        assert_eq!(checkpoint.turn_count, 2);
        assert!(!checkpoint.pending && checkpoint.interrupted_turn_ids.is_empty());
        assert!(m.steer_turn(&id, Input::text("late"), &turn).await.is_err());
        m.shutdown().await;
    });
    assert_eq!(c.calls("turn/start").len(), 1);
    assert_eq!(c.calls("turn/steer").len(), 1);
}

#[test]
fn exact_interruption_survives_cold_verification_and_a_subsequent_turn() {
    let c = fixture();
    let (id, checkpoint) = daemon(async {
        let m = c.manager().await;
        let id = m
            .import_session(c.request.clone())
            .await
            .unwrap()
            .session
            .id;
        let (turn, rx) = active(&m, &id).await;
        assert!(m.interrupt_turn(&id, &turn).await.unwrap().interrupted);
        assert_eq!(terminal(rx, &turn).await, TurnStatus::Interrupted);
        let checkpoint = m
            .get_session(&id)
            .unwrap()
            .session
            .history_commitment
            .unwrap();
        assert!(!checkpoint.pending);
        assert_eq!(checkpoint.turn_count, 2);
        let turns = saved_turns(&c);
        assert_eq!(turns.len(), 2);
        let native = turns[1]["id"].as_str().unwrap();
        assert_eq!(checkpoint.interrupted_turn_ids, [native]);
        assert_eq!(turns[1]["status"], "interrupted");
        assert_eq!(turns[1]["items"].as_array().unwrap().len(), 1);
        assert_eq!(turns[1]["items"][0]["content"][0]["text"], "slow");
        let requests = c.calls("turn/interrupt");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["threadId"], THREAD);
        assert_eq!(requests[0]["turnId"], native);
        let rollout = fs::read_to_string(&c.request.path).unwrap();
        let end: Value = serde_json::from_str(rollout.lines().last().unwrap()).unwrap();
        assert_eq!(end["payload"]["type"], "turn_aborted");
        assert_eq!(end["payload"]["turn_id"], native);
        m.shutdown().await;
        (id, checkpoint)
    });
    daemon(async {
        let m = c.manager().await;
        assert_eq!(
            m.verify_session(&id)
                .await
                .unwrap()
                .history_commitment
                .as_ref(),
            Some(&checkpoint)
        );
        assert_eq!(prompt(&m, &id, "next").await, TurnStatus::Completed);
        m.shutdown().await;
    });
    daemon(async {
        let m = c.manager().await;
        let next = m
            .verify_session(&id)
            .await
            .unwrap()
            .history_commitment
            .unwrap();
        assert_eq!(next.turn_count, 3);
        assert!(!next.pending);
        assert_eq!(next.interrupted_turn_ids, checkpoint.interrupted_turn_ids);
        let turns = saved_turns(&c);
        assert_ne!(turns[1]["id"], turns[2]["id"]);
        assert_eq!(turns[2]["items"][0]["content"][0]["text"], "next");
        m.shutdown().await;
    });
    assert_eq!(c.calls("turn/start").len(), 2);
    assert!(c.calls("thread/start").is_empty());
}

#[test]
fn ambiguous_control_or_missing_abort_keeps_the_checkpoint_pending() {
    for (flag, fault) in [
        ("FAKE_CODEX_ABORT", "missing"),
        ("FAKE_CODEX_ABORT", "wrong"),
        ("FAKE_CODEX_ABORT", "crash"),
        ("FAKE_CODEX_STEER", "wrong"),
        ("FAKE_CODEX_STEER", "error"),
    ] {
        let mut c = fixture();
        c.cfg
            .base_env
            .as_mut()
            .unwrap()
            .push((flag.into(), fault.into()));
        let id = daemon(async {
            let m = c.manager().await;
            let id = m
                .import_session(c.request.clone())
                .await
                .unwrap()
                .session
                .id;
            let (turn, rx) = active(&m, &id).await;
            if flag == "FAKE_CODEX_STEER" {
                assert!(
                    m.steer_turn(&id, Input::text("green"), &turn)
                        .await
                        .is_err()
                );
            } else {
                m.interrupt_turn(&id, &turn).await.unwrap();
            }
            assert_ne!(
                terminal(rx, &turn).await,
                TurnStatus::Completed,
                "{flag} {fault}"
            );
            m.shutdown().await;
            id
        });
        daemon(async {
            let m = c.manager().await;
            let saved = m
                .get_session(&id)
                .unwrap()
                .session
                .history_commitment
                .unwrap();
            assert!(saved.pending, "{flag} {fault}");
            assert_eq!(saved.turn_count, 1);
            assert!(saved.interrupted_turn_ids.is_empty());
            assert!(m.verify_session(&id).await.is_err());
            assert!(m.start_turn(&id, Input::text("never")).await.is_err());
            m.shutdown().await;
        });
        assert_eq!(c.calls("turn/start").len(), 1);
        assert_eq!(c.calls("thread/resume").len(), 1);
        assert!(c.calls("thread/start").is_empty());
    }
}
