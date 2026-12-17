//! The mapper against synthetic examples: grok 1.0.70 and agy 1.4.12.

use auriga_core::DriverEvent;
use auriga_driver_acp::agents::{AGY, Agent, GROK};
use auriga_driver_acp::mapper::{Mapper, Pending, count_replay, load_failure};
use auriga_driver_acp::probe;
use auriga_driver_acp::rpc::RpcError;
use auriga_protocol::*;
use serde_json::Value;

fn path(agent: &str, name: &str) -> String {
    let version = match agent {
        "grok" => "1.0.70",
        _ => "1.4.12",
    };
    format!(
        "{}/../../fixtures/acp/{agent}/{version}/{name}",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn lines(agent: &str, name: &str) -> Vec<Value> {
    let p = path(agent, name);
    std::fs::read_to_string(&p)
        .unwrap_or_else(|e| panic!("{p}: {e}"))
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Feed a fixture through a mapper the way the driver does: each `session/prompt` in the
/// `.in` file is registered once the previous one has ended.
fn run(agent: &Agent, name: &str) -> (Vec<DriverEvent>, Vec<(String, Pending)>) {
    let prompts: Vec<(u64, Option<String>)> = lines(agent.id, &format!("{name}.in.jsonl"))
        .into_iter()
        .filter(|m| m["method"] == "session/prompt")
        .map(|m| {
            (
                m["id"].as_u64().unwrap(),
                m.pointer("/params/_meta/promptId")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            )
        })
        .collect();
    let mut prompts = prompts.into_iter();
    let mut m = Mapper::new(agent.clone(), "t");
    let (id, pid) = prompts.next().unwrap();
    m.prompt_sent(id, pid);
    let mut events = Vec::new();
    let mut pending = Vec::new();
    // Like the driver: history replayed before the session/load answer is dropped.
    let load = lines(agent.id, &format!("{name}.in.jsonl"))
        .into_iter()
        .find(|m| m["method"] == "session/load")
        .map(|m| m["id"].clone());
    let mut loading = load.is_some();
    for v in lines(agent.id, &format!("{name}.out.jsonl")) {
        if loading {
            if v.get("method").is_none() && Some(&v["id"]) == load.as_ref() {
                loading = false;
            }
            if v["method"] == "session/update" {
                continue;
            }
        }
        let out = m.on_message(&v);
        let ended = out
            .events
            .iter()
            .any(|e| matches!(e, DriverEvent::TurnEnded { .. }));
        events.extend(out.events);
        pending.extend(out.pending);
        if ended && let Some((id, pid)) = prompts.next() {
            m.prompt_sent(id, pid);
        }
    }
    (events, pending)
}

fn ends(events: &[DriverEvent]) -> Vec<(TurnStatus, Option<FailureClass>)> {
    events
        .iter()
        .filter_map(|e| match e {
            DriverEvent::TurnEnded {
                status, failure, ..
            } => Some((*status, failure.as_ref().map(|f| f.class))),
            _ => None,
        })
        .collect()
}

fn completed(events: &[DriverEvent]) -> Vec<&Item> {
    events
        .iter()
        .filter_map(|e| match e {
            DriverEvent::ItemCompleted(i) => Some(i),
            _ => None,
        })
        .collect()
}

fn asks(events: &[DriverEvent]) -> Vec<&Approval> {
    events
        .iter()
        .filter_map(|e| match e {
            DriverEvent::Request {
                ask: Ask::Approval(a),
                ..
            } => Some(a),
            _ => None,
        })
        .collect()
}

#[test]
fn grok_text_streams_reasoning_message_and_usage() {
    let (events, pending) = run(&GROK, "text");
    assert!(pending.is_empty());
    let done = completed(&events);
    assert_eq!(
        done.iter().map(|i| i.kind()).collect::<Vec<_>>(),
        ["reasoning", "message", "usage"]
    );
    assert_eq!(done[1].body, ItemBody::Message { text: "hi".into() });
    let ItemBody::Reasoning { text } = &done[0].body else {
        panic!()
    };
    assert_eq!(text, "Example thought");
    match events.last().unwrap() {
        DriverEvent::TurnEnded {
            status: TurnStatus::Completed,
            failure: None,
            usage: Some(u),
        } => {
            assert_eq!(u.input_tokens, 100);
            assert_eq!(u.output_tokens, 10);
            assert_eq!(u.cache_read_tokens, 20);
            assert_eq!(u.model.as_deref(), Some("grok-4.7"));
            assert!((u.cost_usd.unwrap() - 0.001234).abs() < 1e-9);
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(
        ends(&events).len(),
        1,
        "turn_completed, prompt_complete and the RPC answer end it once"
    );
}

#[test]
fn grok_approve_and_deny() {
    let (events, pending) = run(&GROK, "approve");
    let a = asks(&events);
    assert_eq!(a.len(), 2);
    assert_eq!(a[0].approval_kind, ApprovalKind::File);
    assert_eq!(a[0].tool_name, "write");
    assert_eq!(a[0].title, "Write /tmp/example/hello.txt");
    assert_eq!(a[0].input["file_path"], "/tmp/example/hello.txt");
    assert_eq!(a[0].item_id.as_ref().unwrap().as_str(), "call-write");
    assert_eq!(a[1].approval_kind, ApprovalKind::Command);
    assert_eq!(a[1].input["command"], "rm hello.txt");
    assert_eq!(a[1].detail.as_deref(), Some("Remove example file"));
    // JSON-RPC ids of grok's requests are the keys.
    assert_eq!(pending[0].0, "0");
    let Pending::Permission { options, .. } = &pending[1].1 else {
        panic!()
    };
    let kinds: Vec<&str> = options.iter().map(|o| o.kind.as_str()).collect();
    assert_eq!(
        kinds,
        ["allow_always", "allow_once", "reject_once", "reject_always"]
    );

    let done = completed(&events);
    let file = done.iter().find(|i| i.kind() == "file_change").unwrap();
    assert_eq!(file.status, ItemStatus::Completed);
    let ItemBody::FileChange { changes } = &file.body else {
        panic!()
    };
    assert_eq!(changes[0].kind, FileChangeKind::Add);
    assert_eq!(changes[0].diff.as_deref(), Some("+hi\n"));
    let cmd = done.iter().find(|i| i.kind() == "command").unwrap();
    assert_eq!(cmd.status, ItemStatus::Failed);
    // grok ends a turn whose tool was rejected as `cancelled`.
    assert_eq!(
        ends(&events),
        vec![
            (TurnStatus::Completed, None),
            (TurnStatus::Interrupted, None)
        ]
    );
}

#[test]
fn grok_cancel_ends_on_prompt_complete_when_the_rpc_never_answers() {
    // Without `cancelTrigger: ctrl_c`: grok never answers the third session/prompt.
    let (events, _) = run(&GROK, "cancel");
    assert_eq!(
        ends(&events),
        vec![
            (TurnStatus::Completed, None),
            (TurnStatus::Completed, None),
            (TurnStatus::Interrupted, None)
        ]
    );
    let cmds: Vec<&Item> = completed(&events)
        .into_iter()
        .filter(|i| i.kind() == "command")
        .collect();
    let ItemBody::Command {
        command,
        exit_code,
        output,
        ..
    } = &cmds[0].body
    else {
        panic!()
    };
    assert_eq!(command, "rm hello.txt");
    assert_eq!(*exit_code, Some(0));
    assert_eq!(output, "exit: 0\n");
    // The interrupted sleep is closed as cancelled, not left running.
    let sleep = cmds.last().unwrap();
    assert_eq!(sleep.status, ItemStatus::Cancelled);
    let ItemBody::Command { exit_code, .. } = &sleep.body else {
        panic!()
    };
    assert_eq!(*exit_code, None, "grok reports exit_code 0 while running");
}

#[test]
fn grok_e2e_via_auriga() {
    // Simulated session: approval answered, a command, then an interrupt with ctrl_c.
    let (events, _) = run(&GROK, "e2e");
    assert_eq!(
        ends(&events),
        vec![
            (TurnStatus::Completed, None),
            (TurnStatus::Completed, None),
            (TurnStatus::Interrupted, None)
        ]
    );
    assert_eq!(asks(&events).len(), 1);
}

#[test]
fn grok_load_replays_and_lost_load_errors() {
    let out = lines("grok", "load.out.jsonl");
    let (all, convo) = count_replay(&out);
    assert!(all >= 10 && convo >= 4, "{all} {convo}");
    let lost = lines("grok", "load_lost.out.jsonl");
    let err = lost.iter().find(|m| m["id"] == 2).unwrap();
    let f = load_failure(&RpcError::from_value(&err["error"]));
    assert_eq!(f.class, FailureClass::ResumeLost);
    assert!(f.message.contains("Path not found"), "{}", f.message);
}

#[test]
fn grok_resume_turn_after_load() {
    let (events, _) = run(&GROK, "resume");
    assert_eq!(ends(&events), vec![(TurnStatus::Completed, None)]);
    let text: String = completed(&events)
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::Message { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "hello.txt", "replayed messages must be discarded");
}

#[test]
fn agy_verification_reply_fails_as_auth() {
    for name in ["text", "e2e", "resume"] {
        let (events, _) = run(&AGY, name);
        assert_eq!(
            ends(&events),
            vec![(TurnStatus::Failed, Some(FailureClass::Auth))],
            "{name}"
        );
    }
}

#[test]
fn agy_unknown_load_succeeds_with_no_replay() {
    let (_, convo) = count_replay(&lines("agy", "load.out.jsonl"));
    assert_eq!(convo, 2);
    let lost = lines("agy", "load_lost.out.jsonl");
    assert!(
        lost.iter()
            .any(|m| m["id"] == 2 && m.get("result").is_some())
    );
    let (_, convo) = count_replay(&lost);
    assert_eq!(convo, 0, "agy answers an unknown id as if it existed");
    const { assert!(AGY.empty_load_is_lost) };
}

#[test]
fn probes() {
    let s =
        probe::agy_usage(&std::fs::read_to_string(path("agy", "usage_ineligible.json")).unwrap());
    assert!(!s.signed_in);
    let f = s.failure.unwrap();
    assert_eq!(f.class, FailureClass::Auth);
    assert!(f.message.starts_with("Eligibility check failed"));
    let s = probe::grok_models(&std::fs::read_to_string(path("grok", "models.txt")).unwrap());
    assert!(s.signed_in);
    assert!(s.models.contains(&"grok-4.7".to_string()));
}
