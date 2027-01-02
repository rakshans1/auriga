//! Synthetic fixtures for the codex-cli 0.167.0 app-server mapper.

use auriga_core::policy::{auto_decision, effective};
use auriga_core::{DriverEvent, SessionSpec};
use auriga_driver_codex::mapper::{
    Mapper, Pending, classify_error, classify_turn, rate_limit, response, unwrap_shell,
};
use auriga_driver_codex::{probe_from, thread_params, turn_overrides};
use auriga_protocol::rpc::Account;
use auriga_protocol::*;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;

fn lines(name: &str) -> Vec<Value> {
    let path = format!(
        "{}/../../fixtures/codex/0.167.0/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{path}: {e}"))
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// The result of request `id` in a fixture.
fn result_of(out: &[Value], id: u64) -> Value {
    out.iter()
        .find(|m| m["id"] == id && m.get("method").is_none())
        .map(|m| m.get("result").or(m.get("error")).cloned().unwrap())
        .unwrap()
}

/// Feed a fixture through a mapper the way the driver's session loop does.
fn run(name: &str) -> (Vec<DriverEvent>, Vec<(Ask, Pending)>) {
    let sent = lines(&format!("{name}.in.jsonl"));
    let methods: HashMap<u64, String> = sent
        .iter()
        .filter_map(|m| Some((m["id"].as_u64()?, m["method"].as_str()?.to_owned())))
        .collect();
    let mut m = Mapper::new("/tmp/work", vec![]);
    let mut events = Vec::new();
    let mut asks = Vec::new();
    for v in lines(&format!("{name}.out.jsonl")) {
        match (v["method"].as_str(), v.get("id")) {
            (None, Some(id)) => {
                let id = id.as_u64().unwrap();
                if methods.get(&id).map(String::as_str) == Some("turn/start")
                    && let Some(t) = v.pointer("/result/turn/id").and_then(Value::as_str)
                {
                    m.turn_started(t);
                }
            }
            (Some(method), Some(_)) => asks.extend(m.on_request(method, &v["params"])),
            (Some("account/rateLimits/updated"), None) => {
                events.extend(m.on_rate_limits(&v["params"]["rateLimits"]))
            }
            (Some(method), None) => events.extend(m.on_notification(method, &v["params"])),
            _ => {}
        }
    }
    (events, asks)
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

fn ends(events: &[DriverEvent]) -> Vec<TurnStatus> {
    events
        .iter()
        .filter_map(|e| match e {
            DriverEvent::TurnEnded { status, .. } => Some(*status),
            _ => None,
        })
        .collect()
}

fn approval(a: &Ask) -> &Approval {
    match a {
        Ask::Approval(a) => a,
        Ask::Question(_) => panic!("not an approval"),
    }
}

#[test]
fn command_approvals_accept_and_decline() {
    let (events, asks) = run("approve");
    assert_eq!(
        ends(&events),
        [TurnStatus::Completed, TurnStatus::Completed]
    );
    assert_eq!(asks.len(), 3);
    let first = approval(&asks[0].0);
    assert_eq!(first.approval_kind, ApprovalKind::Command);
    // The shell wrapper is gone, so always_ask sees the command itself.
    assert_eq!(first.input["command"], "cat README.md && echo ok");
    assert_eq!(
        first.input["raw_command"],
        "/bin/zsh -lc 'cat README.md && echo ok'"
    );
    assert!(first.item_id.is_some());
    // codex 0.167 offers no acceptForSession for untrusted command approvals.
    assert_eq!(asks[0].1, Pending::Command { session_ok: false });

    let items = completed(&events);
    let commands: Vec<(&str, ItemStatus, Option<i32>)> = items
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::Command {
                command, exit_code, ..
            } => Some((command.as_str(), i.status, *exit_code)),
            _ => None,
        })
        .collect();
    assert_eq!(commands.len(), 3);
    assert_eq!(commands[0].1, ItemStatus::Completed);
    assert_eq!(commands[0].2, Some(0));
    assert_eq!(commands[1].1, ItemStatus::Failed);
    assert_eq!(commands[1].2, Some(255));
    assert_eq!(commands[2].1, ItemStatus::Declined);
    let messages: Vec<&str> = items
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::Message { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(messages, ["done", "refused"]);
    // One rate_limit per turn (codex repeats the same snapshot after every model call).
    let limits: Vec<&RateLimit> = items
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::RateLimit(r) => Some(r),
            _ => None,
        })
        .collect();
    assert_eq!(limits.len(), 2);
    assert_eq!(limits[0].windows[0].window, "seven_day");
    assert_eq!(limits[0].windows[0].used_percent, Some(25.0));
    // Per-turn usage from the thread's cumulative totals.
    let usage: Vec<&Usage> = items
        .iter()
        .filter_map(|i| match &i.body {
            ItemBody::Usage(u) => Some(u),
            _ => None,
        })
        .collect();
    assert_eq!(usage.len(), 2);
    assert!(usage[0].input_tokens > 0 && usage[0].output_tokens > 0);
    assert!(usage[1].cache_read_tokens > 0);
    assert_eq!(usage[0].model.as_deref(), None);
}

#[test]
fn file_change_approval_then_steer_and_interrupt() {
    let (events, asks) = run("patch_steer_interrupt");
    assert_eq!(
        ends(&events),
        [TurnStatus::Completed, TurnStatus::Interrupted]
    );
    let file = approval(&asks[0].0);
    assert_eq!(file.approval_kind, ApprovalKind::File);
    assert_eq!(file.title, "Edit /tmp/work/hello.txt");
    assert_eq!(file.input["file_path"], "/tmp/work/hello.txt");
    assert_eq!(asks[0].1, Pending::File);
    let items = completed(&events);
    let change = items
        .iter()
        .find_map(|i| match &i.body {
            ItemBody::FileChange { changes } => Some((i.status, changes[0].clone())),
            _ => None,
        })
        .unwrap();
    assert_eq!(change.0, ItemStatus::Completed);
    assert_eq!(change.1.kind, FileChangeKind::Add);
    assert_eq!(change.1.diff.as_deref(), Some("+hi\n"));
    // The interrupted command never gets its item/completed; the turn end cancels it.
    let sleep = items
        .iter()
        .find(|i| matches!(&i.body, ItemBody::Command { command, .. } if command == "sleep 20"))
        .unwrap();
    assert_eq!(sleep.status, ItemStatus::Cancelled);
    // Message deltas add up to the final text.
    let deltas: String = events
        .iter()
        .filter_map(|e| match e {
            DriverEvent::ItemDelta {
                field: DeltaField::Text,
                delta,
                ..
            } => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(deltas, "done");
}

#[test]
fn resume_errors_are_lost_resumes() {
    let out = lines("resume.out.jsonl");
    let ok = result_of(&out, 2);
    assert!(ok["thread"]["id"].is_string());
    for id in [3, 4] {
        let msg = result_of(&out, id)["message"].as_str().unwrap().to_owned();
        assert_eq!(
            classify_error(&msg, None, None).class,
            FailureClass::ResumeLost,
            "{msg}"
        );
    }
    assert_eq!(
        result_of(&out, 5)["message"],
        "no active turn to steer",
        "steer on an idle thread"
    );
    assert_eq!(result_of(&out, 6)["message"], "no active turn to interrupt");
}

#[test]
fn probe_from_fixture_results() {
    let out = lines("probe.out.jsonl");
    let ua = result_of(&out, 1)["userAgent"].as_str().unwrap().to_owned();
    assert!(ua.starts_with("auriga/0.167.0 "));
    let p = probe_from(
        "default".into(),
        Some("0.167.0".into()),
        &result_of(&out, 2),
        Some(&result_of(&out, 4)),
        Some(&result_of(&out, 3)),
    );
    assert!(p.signed_in);
    assert_eq!(p.plan.as_deref(), Some("plus"));
    assert_eq!(p.email.as_deref(), Some("user@example.com"));
    assert_eq!(p.api_key_source.as_deref(), Some("none"));
    assert_eq!(p.models, ["example-model"]);
    let limits = p.limits.unwrap();
    assert_eq!(limits.limit_status, RateLimitStatus::Allowed);
    assert_eq!(limits.windows[0].window, "seven_day");
    assert_eq!(
        limits.windows[0].reset_at.as_deref(),
        Some("2030-01-01T00:00:00.000Z")
    );
    let signed_out = probe_from(
        "default".into(),
        None,
        &json!({"account": null, "requiresOpenaiAuth": true}),
        None,
        None,
    );
    assert!(!signed_out.signed_in);
    assert_eq!(signed_out.failure.unwrap().class, FailureClass::Auth);
}

#[test]
fn decisions_map_to_codex_answers() {
    let cmd = |ok| Pending::Command { session_ok: ok };
    let deny = Decision::Deny { message: None };
    let stop = Decision::DenyAndStop { message: None };
    let session = Decision::AllowForSession { rule: None };
    assert_eq!(response(&cmd(true), &Decision::Allow)["decision"], "accept");
    assert_eq!(
        response(&cmd(true), &session)["decision"],
        "acceptForSession"
    );
    assert_eq!(response(&cmd(false), &session)["decision"], "accept");
    assert_eq!(response(&cmd(true), &deny)["decision"], "decline");
    assert_eq!(response(&cmd(true), &stop)["decision"], "cancel");
    assert_eq!(
        response(&Pending::File, &session)["decision"],
        "acceptForSession"
    );
    assert_eq!(response(&Pending::File, &stop)["decision"], "cancel");
    let q = Pending::Question {
        ids: vec![("Which color?".into(), "color".into())],
    };
    let answer = Decision::Answer {
        answers: [("Which color?".to_string(), "Blue".to_string())].into(),
    };
    assert_eq!(
        response(&q, &answer),
        json!({"answers": {"color": {"answers": ["Blue"]}}})
    );
    assert_eq!(response(&q, &deny), json!({"answers": {}}));
    let perms = Pending::Permissions {
        requested: json!({"network": {"enabled": true}, "fileSystem": null}),
    };
    assert_eq!(
        response(&perms, &session),
        json!({"permissions": {"network": {"enabled": true}}, "scope": "session"})
    );
    assert_eq!(
        response(&perms, &deny),
        json!({"permissions": {}, "scope": "turn"})
    );
}

fn spec(mode: PolicyMode, network: bool) -> SessionSpec {
    let mut policy = Policy::with_mode(mode);
    policy.network = network;
    policy.allow_dirs = vec!["/extra".into()];
    SessionSpec {
        session: "ses_x".into(),
        cwd: "/w".into(),
        model: Some("example-model".into()),
        effort: Some("low".into()),
        policy: effective(&policy),
        account: Account {
            id: "default".into(),
            provider: "codex".into(),
            dir: None,
        },
        resume: None,
        env: Default::default(),
        from_shell: Vec::new(),
        cli_path: None,
    }
}

#[test]
fn policy_maps_to_approval_and_sandbox_never_never() {
    for (mode, approval, sandbox) in [
        (PolicyMode::Ask, "untrusted", "workspace-write"),
        (PolicyMode::AutoEdits, "untrusted", "workspace-write"),
        (PolicyMode::Auto, "on-request", "workspace-write"),
        (PolicyMode::Full, "untrusted", "danger-full-access"),
    ] {
        let t = thread_params(&spec(mode, true));
        assert_eq!(t["approvalPolicy"], approval);
        assert_eq!(t["sandbox"], sandbox);
        assert!(t.get("config").is_none());
        let o = turn_overrides(&spec(mode, true));
        assert_eq!(o["approvalPolicy"], approval);
        assert_eq!(o["effort"], "low");
        if mode != PolicyMode::Full {
            assert_eq!(o["sandboxPolicy"]["type"], "workspaceWrite");
            assert_eq!(o["sandboxPolicy"]["writableRoots"], json!(["/extra"]));
            assert_eq!(
                o["sandboxPolicy"]["networkAccess"],
                mode != PolicyMode::Auto
            );
        }
    }
    let offline = spec(PolicyMode::Ask, false);
    assert_eq!(thread_params(&offline)["config"]["web_search"], "disabled");
    assert_eq!(
        turn_overrides(&offline)["sandboxPolicy"]["networkAccess"],
        false
    );
    let mut resumed = spec(PolicyMode::Ask, true);
    resumed.resume = Some("thr".into());
    assert_eq!(thread_params(&resumed)["threadId"], "thr");
}

#[test]
fn always_ask_holds_for_wrapped_commands_in_full() {
    let m = Mapper::new("/w", vec![]);
    let ask = |cmd: &str| {
        m.on_request(
            "item/commandExecution/requestApproval",
            &json!({"command": cmd, "cwd": "/w", "itemId": "exec-1"}),
        )
        .unwrap()
        .0
    };
    let p = effective(&Policy::with_mode(PolicyMode::Full));
    let cwd = Path::new("/w");
    assert_eq!(
        auto_decision(&p, &ask("/bin/zsh -lc 'cargo test'"), cwd),
        Some(Decision::Allow)
    );
    assert_eq!(
        auto_decision(&p, &ask("/bin/zsh -lc \"cd x && git push origin\""), cwd),
        None
    );
}

#[test]
fn auto_edits_allows_patches_only_when_every_path_is_inside() {
    let mut m = Mapper::new("/w", vec![]);
    let started = |paths: &[&str]| {
        json!({"item": {"type": "fileChange", "id": "p1", "status": "inProgress",
            "changes": paths.iter().map(|p| json!({"path": p, "kind": {"type": "update", "move_path": null}, "diff": "@@ -1 +1 @@\n-a\n+b\n"})).collect::<Vec<_>>()},
            "threadId": "t", "turnId": "u"})
    };
    let p = effective(&Policy::with_mode(PolicyMode::AutoEdits));
    m.on_notification("item/started", &started(&["/w/a", "/w/b"]));
    let (inside, _) = m
        .on_request("item/fileChange/requestApproval", &json!({"itemId": "p1"}))
        .unwrap();
    assert_eq!(
        auto_decision(&p, &inside, Path::new("/w")),
        Some(Decision::Allow)
    );
    let mut m = Mapper::new("/w", vec![]);
    m.on_notification("item/started", &started(&["/w/a", "/etc/hosts"]));
    let (outside, _) = m
        .on_request("item/fileChange/requestApproval", &json!({"itemId": "p1"}))
        .unwrap();
    assert_eq!(approval(&outside).title, "Edit /w/a and 1 more");
    assert_eq!(auto_decision(&p, &outside, Path::new("/w")), None);
}

#[test]
fn shell_unwrapping() {
    assert_eq!(unwrap_shell("/bin/zsh -lc 'sleep 20'"), "sleep 20");
    assert_eq!(unwrap_shell("bash -c \"echo \\\"hi\\\"\""), "echo \"hi\"");
    assert_eq!(unwrap_shell("/bin/zsh -lc 'echo '\\''x'\\'''"), "echo 'x'");
    assert_eq!(unwrap_shell("ls -la"), "ls -la");
    assert_eq!(
        unwrap_shell("/usr/bin/python3 -c 'x'"),
        "/usr/bin/python3 -c 'x'"
    );
}

#[test]
fn usage_limit_is_limited_with_reset() {
    let rl = rate_limit(&json!({"limitId": "codex", "primary": {"usedPercent": 100, "windowDurationMins": 300, "resetsAt": 1893456000}, "secondary": {"usedPercent": 40, "windowDurationMins": 10080, "resetsAt": 1893542400}, "rateLimitReachedType": "rateLimitReached"})).unwrap();
    assert_eq!(rl.limit_status, RateLimitStatus::Rejected);
    assert_eq!(rl.windows[0].window, "five_hour");
    let (status, failure) = classify_turn(
        Some("failed"),
        Some(
            &json!({"message": "You've hit your usage limit.", "codexErrorInfo": "usageLimitExceeded"}),
        ),
        Some(&rl),
    );
    assert_eq!(status, TurnStatus::Failed);
    let f = failure.unwrap();
    assert_eq!(f.class, FailureClass::UsageLimit);
    assert_eq!(f.reset_at.as_deref(), Some("2030-01-01T00:00:00.000Z"));
    let auth = classify_error(
        "stream failed",
        Some(&json!({"responseStreamConnectionFailed": {"httpStatusCode": 401}})),
        None,
    );
    assert_eq!(auth.class, FailureClass::Auth);
    assert_eq!(
        classify_turn(Some("interrupted"), None, None),
        (TurnStatus::Interrupted, None)
    );
}
