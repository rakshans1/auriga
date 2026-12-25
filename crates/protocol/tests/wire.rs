use auriga_protocol::*;
use serde_json::json;

fn roundtrip<T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug>(
    v: &T,
) -> serde_json::Value {
    let j = serde_json::to_value(v).unwrap();
    let back: T = serde_json::from_value(j.clone()).unwrap();
    assert_eq!(&back, v);
    j
}

#[test]
fn approval_request_item_is_flat() {
    let item = Item::new(
        "req_1",
        ItemStatus::InProgress,
        ItemBody::Request(Box::new(Request {
            request_id: "req_1".into(),
            state: RequestState::Pending,
            options: DecisionKind::APPROVAL.to_vec(),
            ask: Ask::Approval(Approval {
                approval_kind: ApprovalKind::File,
                title: "Write hello.txt".into(),
                detail: None,
                tool_name: "Write".into(),
                input: json!({"file_path": "/tmp/hello.txt", "content": "hi"}),
                item_id: Some("toolu_1".into()),
                blocked_path: None,
                reason: None,
                session_updates: Vec::new(),
            }),
            decision: None,
            answered_by: None,
        })),
    );
    let j = roundtrip(&item);
    assert_eq!(j["kind"], "request");
    assert_eq!(j["request_kind"], "approval");
    assert_eq!(j["request_id"], "req_1");
    assert_eq!(j["approval_kind"], "file");
    assert_eq!(j["tool_name"], "Write");
    assert_eq!(
        j["options"],
        json!(["allow", "allow_for_session", "deny", "deny_and_stop"])
    );
}

#[test]
fn event_envelope_is_flat() {
    let ev = Event {
        cursor: 7,
        session: "ses_1".into(),
        seq: 3,
        turn: Some("turn_1".into()),
        at: "2026-12-05T12:00:00.000Z".into(),
        body: EventBody::ItemDelta {
            item_id: "msg_1".into(),
            field: DeltaField::Text,
            delta: "hi".into(),
        },
    };
    let j = roundtrip(&ev);
    assert_eq!(j["type"], "item.delta");
    assert_eq!(j["field"], "text");
    let term = Event {
        body: EventBody::TurnTerminal {
            status: TurnStatus::Failed,
            failure: Some(
                Failure::new(FailureClass::UsageLimit, "limit")
                    .with_reset_at(Some("2026-12-05T17:00:00Z".into())),
            ),
            usage: None,
        },
        ..ev
    };
    let j = roundtrip(&term);
    assert_eq!(j["failure"]["class"], "usage_limit");
    assert_eq!(j["failure"]["retryable"], true);
}

#[test]
fn decisions_parse_from_ui_json() {
    let d: Decision = serde_json::from_value(json!({"kind": "deny", "message": "no"})).unwrap();
    assert_eq!(
        d,
        Decision::Deny {
            message: Some("no".into())
        }
    );
    let d: Decision = serde_json::from_value(json!({"kind": "allow_for_session"})).unwrap();
    assert_eq!(d, Decision::AllowForSession { rule: None });
    let d: Decision =
        serde_json::from_value(json!({"kind": "answer", "answers": {"Which?": "A"}})).unwrap();
    assert_eq!(d.kind(), DecisionKind::Answer);
}

#[test]
fn policy_defaults() {
    let p: Policy = serde_json::from_value(json!({"mode": "auto_edits"})).unwrap();
    assert!(p.network);
    assert!(!p.allow_api_keys);
    let p: Policy = serde_json::from_value(json!({})).unwrap();
    assert_eq!(p.mode, PolicyMode::Ask);
    assert_eq!(
        serde_json::to_value(SessionState::NeedsYou).unwrap(),
        "needs_you"
    );
}

#[test]
fn flattened_fields_never_collide() {
    let info = SessionInfo {
        continued: false,
        background_tasks: 0,
        active_turn_id: None,
        history_commitment: None,
        source_policy: None,
        strict_resume: false,
        home: None,
        path: None,
        expected_turn_count: None,
        expected_last_turn_id: None,
        id: "ses_1".into(),
        provider: "claude".into(),
        account: "default".into(),
        native_id: None,
        cwd: "/w".into(),
        model: None,
        effort: None,
        policy: Policy::default(),
        labels: Default::default(),
        env: Default::default(),
        state: SessionState::Idle,
        limited: None,
        title: None,
        created_at: "t".into(),
        updated_at: "t".into(),
        turns: 0,
        pending_requests: 0,
        live: false,
        last_cursor: 0,
    };
    let ev = Event {
        cursor: 1,
        session: "ses_1".into(),
        seq: 1,
        turn: None,
        at: "t".into(),
        body: EventBody::SessionCreated {
            info: Box::new(info),
        },
    };
    let j = roundtrip(&ev);
    assert_eq!(j["session"], "ses_1");
    let rl = Item::new(
        "rl_1",
        ItemStatus::Completed,
        ItemBody::RateLimit(RateLimit {
            limit_status: RateLimitStatus::Rejected,
            windows: vec![RateWindow {
                window: "five_hour".into(),
                status: RateLimitStatus::Rejected,
                used_percent: Some(100.0),
                reset_at: None,
            }],
        }),
    );
    let j = roundtrip(&rl);
    assert_eq!(j["status"], "completed");
    assert_eq!(j["limit_status"], "rejected");
    // Missing policy means ask with network on.
    assert!(Policy::default().network);
    assert_eq!(
        serde_json::to_value(Policy::default()).unwrap(),
        json!({"mode": "ask"})
    );
}

#[test]
fn committed_schema_is_current() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../schema/auriga.schema.json"
    );
    let committed = std::fs::read_to_string(path).expect("run `just schema`");
    let fresh =
        serde_json::to_string_pretty(&auriga_protocol::schema::protocol_schema()).unwrap() + "\n";
    assert!(
        committed == fresh,
        "schema/auriga.schema.json is stale: run `just schema`"
    );
}
