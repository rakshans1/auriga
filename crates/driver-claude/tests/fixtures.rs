//! The mapper against synthetic claude 2.1.322 streams.

use auriga_core::DriverEvent;
use auriga_driver_claude::mapper::{
    Mapper, PendingPermission, classify_result, permission_response,
};
use auriga_driver_claude::{probe_from_initialize, session_args};
use auriga_protocol::*;
use serde_json::{Value, json};

fn lines(name: &str) -> Vec<Value> {
    let path = format!(
        "{}/../../fixtures/claude/2.1.322/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{path}: {e}"))
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Feed a fixture through a mapper (control responses are the transport's business).
fn run(name: &str) -> (Vec<DriverEvent>, Vec<(String, PendingPermission)>) {
    let mut m = Mapper::new();
    let mut events = Vec::new();
    let mut perms = Vec::new();
    for v in lines(name) {
        if v["type"] == "control_response" {
            continue;
        }
        let (e, p) = m.on_message(&v);
        events.extend(e);
        perms.extend(p);
    }
    (events, perms)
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

#[test]
fn text_turn_streams_a_message() {
    let (events, perms) = run("text.out.jsonl");
    assert!(perms.is_empty());
    assert!(
        matches!(&events[0], DriverEvent::Native { native_id, model }
        if native_id == "session_text" && model.as_deref() == Some("claude-haiku-5-5"))
    );
    let deltas: String = events
        .iter()
        .filter_map(|e| match e {
            DriverEvent::ItemDelta {
                delta,
                field: DeltaField::Text,
                ..
            } => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(deltas, "hi there");
    let done = completed(&events);
    let msg = done.iter().find(|i| i.kind() == "message").unwrap();
    assert_eq!(
        msg.body,
        ItemBody::Message {
            text: "hi there".into()
        }
    );
    // The assistant message repeats streamed text: no duplicate item.
    assert_eq!(done.iter().filter(|i| i.kind() == "message").count(), 1);
    let rl = done.iter().find_map(|i| match &i.body {
        ItemBody::RateLimit(r) => Some(r),
        _ => None,
    });
    let rl = rl.unwrap();
    assert_eq!(rl.limit_status, RateLimitStatus::Allowed);
    assert_eq!(rl.windows[0].window, "seven_day");
    assert_eq!(rl.windows[0].used_percent, Some(25.0));
    assert_eq!(
        rl.windows[0].reset_at.as_deref(),
        Some("2030-01-01T00:00:00.000Z")
    );
    let usage = done.iter().find_map(|i| match &i.body {
        ItemBody::Usage(u) => Some(u),
        _ => None,
    });
    assert_eq!(usage.unwrap().output_tokens, 5);
    assert_eq!(ends(&events), vec![(TurnStatus::Completed, None)]);
}

#[test]
fn approvals_map_to_requests_and_file_changes() {
    let (events, perms) = run("approve.out.jsonl");
    let asks: Vec<&Ask> = events
        .iter()
        .filter_map(|e| match e {
            DriverEvent::Request { ask, .. } => Some(ask),
            _ => None,
        })
        .collect();
    assert_eq!(asks.len(), 2);
    let Ask::Approval(write) = asks[0] else {
        panic!()
    };
    assert_eq!(write.approval_kind, ApprovalKind::File);
    assert_eq!(write.tool_name, "Write");
    assert_eq!(write.title, "Write /example/hello.txt");
    assert_eq!(write.item_id.as_ref().unwrap().as_str(), "toolu_write");
    let Ask::Approval(edit) = asks[1] else {
        panic!()
    };
    assert_eq!(edit.tool_name, "Edit");
    assert_eq!(perms[0].0, "req_write");
    assert_eq!(perms[0].1.suggestions[0]["mode"], "acceptEdits");

    let done = completed(&events);
    let files: Vec<&FileChange> = done
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::FileChange { changes } => changes.first(),
            _ => None,
        })
        .collect();
    assert_eq!(files.len(), 2);
    assert_eq!(files[0].kind, FileChangeKind::Add);
    assert_eq!(files[0].diff.as_deref(), Some("+hi\n"));
    assert_eq!(files[1].kind, FileChangeKind::Update);
    let diff = files[1].diff.as_deref().unwrap();
    assert!(diff.starts_with("@@ -1,1 +1,1 @@\n-hi\n"), "{diff}");
    assert!(diff.contains("+hey\n"));
    let cmd = done.iter().find(|i| i.kind() == "command").unwrap();
    assert!(
        matches!(&cmd.body, ItemBody::Command { command, exit_code: Some(0), .. } if command == "ls")
    );
    let read = done
        .iter()
        .find(|i| matches!(&i.body, ItemBody::Tool { name, .. } if name == "Read"))
        .unwrap();
    assert_eq!(read.status, ItemStatus::Completed);
    // Reasoning arrived (empty: the model's thinking display is omitted).
    assert!(done.iter().any(|i| i.kind() == "reasoning"));
    assert_eq!(ends(&events).len(), 3);
}

#[test]
fn deny_deny_and_stop_and_interrupt() {
    let (events, perms) = run("deny.out.jsonl");
    assert_eq!(perms.len(), 2);
    let Ask::Approval(a) = events
        .iter()
        .find_map(|e| match e {
            DriverEvent::Request { ask, .. } => Some(ask),
            _ => None,
        })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(a.approval_kind, ApprovalKind::Command);
    assert_eq!(a.title, "Run `touch denied.txt`");
    let failed_cmds: Vec<_> = completed(&events)
        .into_iter()
        .filter(|i| i.kind() == "command" && i.status == ItemStatus::Failed)
        .collect();
    assert_eq!(
        failed_cmds.len(),
        2,
        "denied commands complete as failed tool results"
    );
    assert_eq!(
        ends(&events),
        vec![
            (TurnStatus::Completed, None),
            (TurnStatus::Interrupted, None), // deny with interrupt:true → aborted_tools
            (TurnStatus::Interrupted, None), // interrupt control request → aborted_streaming
            (TurnStatus::Completed, None),
        ]
    );
}

#[test]
fn resume_continues_the_same_native_session() {
    let (events, _) = run("resume.out.jsonl");
    assert!(
        matches!(&events[0], DriverEvent::Native { native_id, .. } if native_id == "session_text")
    );
    assert_eq!(ends(&events), vec![(TurnStatus::Completed, None)]);
}

#[test]
fn resume_lost_is_classified() {
    let v = &lines("resume_lost.out.jsonl")[0];
    let (status, failure) = classify_result(v, None);
    assert_eq!(status, TurnStatus::Failed);
    let f = failure.unwrap();
    assert_eq!(f.class, FailureClass::ResumeLost);
    assert!(f.message.contains("No conversation found"));
}

#[test]
fn probe_reads_the_initialize_response() {
    let resp = lines("probe.out.jsonl")
        .into_iter()
        .find(|v| v["type"] == "control_response")
        .unwrap();
    let p = probe_from_initialize(&resp["response"]["response"], "default".into());
    assert!(p.signed_in);
    assert_eq!(p.plan.as_deref(), Some("Example Plan"));
    assert_eq!(p.version.as_deref(), Some("2.1.322"));
    assert!(p.models.contains(&"haiku".to_string()));
    assert_eq!(p.api_key_source.as_deref(), Some("none"));
}

#[test]
fn set_permission_mode_round_trip() {
    let out = lines("mode.out.jsonl");
    let ok = out
        .iter()
        .find(|v| v["response"]["request_id"] == "req_2")
        .unwrap();
    assert_eq!(ok["response"]["response"]["mode"], "acceptEdits");
    let err = out
        .iter()
        .find(|v| v["response"]["request_id"] == "req_3")
        .unwrap();
    assert_eq!(err["response"]["subtype"], "error");
}

#[test]
fn decisions_become_permission_results() {
    let p = PendingPermission {
        tool_name: "Bash".into(),
        input: json!({"command": "touch x"}),
        suggestions: vec![
            json!({"type":"addRules","rules":[{"toolName":"Bash","ruleContent":"touch x"}],"behavior":"allow","destination":"localSettings"}),
        ],
        tool_use_id: Some("toolu_1".into()),
    };
    assert_eq!(
        permission_response(&p, &Decision::Allow),
        json!({"behavior":"allow","updatedInput":{"command":"touch x"},"toolUseID":"toolu_1"})
    );
    let s = permission_response(&p, &Decision::AllowForSession { rule: None });
    assert_eq!(
        s["updatedPermissions"][0]["destination"], "session",
        "never written to settings files"
    );
    let r = permission_response(
        &p,
        &Decision::AllowForSession {
            rule: Some("Bash(npm test:*)".into()),
        },
    );
    assert_eq!(
        r["updatedPermissions"][0]["rules"][0],
        json!({"toolName":"Bash","ruleContent":"npm test:*"})
    );
    assert_eq!(
        permission_response(
            &p,
            &Decision::Deny {
                message: Some("no".into())
            }
        ),
        json!({"behavior":"deny","message":"no","toolUseID":"toolu_1"})
    );
    let stop = permission_response(&p, &Decision::DenyAndStop { message: None });
    assert_eq!(stop["interrupt"], true);
    let q = PendingPermission {
        tool_name: "AskUserQuestion".into(),
        input: json!({"questions":[{"question":"Which?"}]}),
        suggestions: vec![],
        tool_use_id: None,
    };
    let a = permission_response(
        &q,
        &Decision::Answer {
            answers: [("Which?".to_string(), "A".to_string())].into(),
        },
    );
    assert_eq!(a["updatedInput"]["answers"]["Which?"], "A");
}

#[test]
fn args_map_policy() {
    let spec = auriga_core::SessionSpec {
        session: "ses_1".into(),
        cwd: "/tmp".into(),
        model: Some("haiku".into()),
        effort: None,
        policy: auriga_core::policy::effective(&Policy {
            mode: PolicyMode::AutoEdits,
            allow_dirs: vec!["/extra".into()],
            network: false,
            always_ask: vec![],
            claude_permission_mode: None,
            claude_bypass_available: true,
            allow_api_keys: false,
            claude_shell_env: false,
        }),
        account: rpc::Account {
            id: "default".into(),
            provider: "claude".into(),
            dir: None,
        },
        resume: Some("abc".into()),
        env: Default::default(),
        from_shell: Vec::new(),
        cli_path: None,
    };
    let mut own = spec.clone();
    own.policy = Policy::with_mode(PolicyMode::Ask);
    own.policy.claude_permission_mode = Some(ClaudePermissionMode::BypassPermissions);
    own.policy = auriga_core::policy::effective(&own.policy);
    let j = session_args(&own).join(" ");
    assert!(j.contains("--permission-mode bypassPermissions") && !j.contains("--settings"));
    // Bypass is made available only next to another mode of Claude's own.
    assert!(!j.contains("dangerously"));
    own.policy.claude_permission_mode = Some(ClaudePermissionMode::Default);
    own.policy.claude_bypass_available = true;
    assert!(session_args(&own).contains(&"--allow-dangerously-skip-permissions".to_string()));

    let a = session_args(&spec);
    let j = a.join(" ");
    assert!(j.starts_with(
        "-p --add-dir /extra --disallowedTools WebFetch WebSearch --input-format stream-json"
    ));
    assert!(j.contains("--permission-prompt-tool stdio"));
    assert!(j.contains("--permission-mode acceptEdits") && !j.contains("dangerously"));
    assert!(j.contains("--model haiku"));
    assert!(j.contains("--resume abc"));
    let settings = &a[a.iter().position(|x| x == "--settings").unwrap() + 1];
    assert!(settings.contains("Bash(git push:*)"));
}

#[test]
fn unclosed_text_is_cancelled_at_turn_end() {
    // Real claude 2.1.322 closes its blocks on interrupt (see deny.out.jsonl); a stream that
    // ends without a block stop still completes the item.
    let mut m = Mapper::new();
    let mut events = Vec::new();
    for v in [
        json!({"type":"stream_event","event":{"type":"message_start","message":{"id":"m1"}},"api_message_id":"m1"}),
        json!({"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}},"api_message_id":"m1"}),
        json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"one two"}},"api_message_id":"m1"}),
        json!({"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"aborted_streaming","errors":[]}),
    ] {
        events.extend(m.on_message(&v).0);
    }
    let msg = completed(&events)
        .into_iter()
        .find(|i| i.kind() == "message")
        .unwrap()
        .clone();
    assert_eq!(msg.status, ItemStatus::Cancelled);
    assert_eq!(
        msg.body,
        ItemBody::Message {
            text: "one two".into()
        }
    );
    assert_eq!(ends(&events), vec![(TurnStatus::Interrupted, None)]);
}

#[test]
fn cost_is_per_turn_although_claude_reports_it_cumulatively() {
    let (events, _) = run("deny.out.jsonl");
    let costs: Vec<f64> = events
        .iter()
        .filter_map(|e| match e {
            DriverEvent::TurnEnded { usage: Some(u), .. } => u.cost_usd,
            _ => None,
        })
        .map(|c| (c * 1e8).round() / 1e8)
        .collect();
    assert_eq!(costs, vec![0.001, 0.0002, 0.0, 0.0003]);
}

#[test]
fn a_turn_claude_began_does_not_answer_a_waiting_message() {
    let mut m = Mapper::new();
    let init = json!({"type":"system","subtype":"init","session_id":"s","model":"m"});
    let own = json!({"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed",
        "origin":{"kind":"task-notification"}});
    let ended = |ev: &[DriverEvent]| {
        ev.iter()
            .any(|e| matches!(e, DriverEvent::TurnEnded { .. }))
    };
    let (ev, _) = m.on_message(&init);
    assert!(ev.contains(&DriverEvent::TurnBegan));
    m.sent_user("u1".into(), true);
    assert!(!ended(&m.on_message(&own).0));
    let (ev, _) = m.on_message(&init);
    assert!(!ev.contains(&DriverEvent::TurnBegan));
    let mut answer = own.clone();
    answer["origin"] = json!({"kind":"human"});
    answer["user_message_uuids"] = json!(["u1"]);
    assert!(ended(&m.on_message(&answer).0));
    // Alone, it is a turn of its own.
    assert!(m.on_message(&init).0.contains(&DriverEvent::TurnBegan));
    assert!(ended(&m.on_message(&own).0));
}
