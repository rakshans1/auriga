//! A fake ACP agent for tests. Speaks JSON-RPC on stdio like `agy acp` / `grok agent stdio`.
//!
//! Prompts choose the behaviour:
//! - contains `write`: a `tool_call` (edit) and a `session/request_permission`; allow writes
//!   the file and completes the tool, reject fails it, cancelled ends the turn `cancelled`.
//! - contains `sleep`: an `execute` tool call that runs until `session/cancel`.
//! - contains `limit`: the prompt fails with a quota error.
//! - anything else: two `agent_message_chunk`s, "hi" and " there", and `end_turn`.
//!
//! `session/load` of an id starting with `lost` fails like grok ("Path not found."); any other
//! id replays one user and one agent chunk first; `FAKE_ACP_LOSE` makes new sessions `lost-…`. Every stdin line is appended to
//! `$FAKE_ACP_LOG`, and the first line of that log records argv and whether
//! `GEMINI_API_KEY` reached the process.

use serde_json::{Value, json};
use std::io::{BufRead, Write};

struct Turn {
    rpc_id: Value,
    /// The permission request id we are waiting on, and the file to write.
    waiting: Option<(u64, String)>,
    sleeping: bool,
}

fn out(v: Value) {
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "{v}");
    let _ = o.flush();
}

fn update(session: &str, u: Value) {
    out(json!({ "jsonrpc": "2.0", "method": "session/update",
        "params": { "sessionId": session, "update": u } }));
}

fn end(turn: Turn, stop: &str) {
    out(json!({ "jsonrpc": "2.0", "id": turn.rpc_id, "result": {
        "stopReason": stop,
        "_meta": { "usage": { "inputTokens": 10, "outputTokens": 2, "costUsdTicks": 1000000 } },
    }}));
}

fn main() {
    let log_path = std::env::var("FAKE_ACP_LOG").ok();
    let mut log = log_path.as_ref().and_then(|p| {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .ok()
    });
    if let Some(l) = log.as_mut() {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let _ = writeln!(
            l,
            "{}",
            json!({ "argv": args, "gemini_key": std::env::var("GEMINI_API_KEY").is_ok() })
        );
    }
    let cwd = std::env::current_dir().unwrap_or_default();
    let mut session = String::new();
    let mut turn: Option<Turn> = None;
    let mut next_req = 100u64;
    let mut n_sessions = 0;
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        if let Some(l) = log.as_mut() {
            let _ = writeln!(l, "{line}");
        }
        let Ok(m) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let id = m.get("id").cloned().unwrap_or(Value::Null);
        let params = m.get("params").cloned().unwrap_or(Value::Null);
        match m.get("method").and_then(Value::as_str) {
            Some("initialize") => out(json!({ "jsonrpc": "2.0", "id": id, "result": {
                "protocolVersion": 1,
                "agentCapabilities": { "loadSession": true },
                "authMethods": [],
            }})),
            Some("session/new") => {
                n_sessions += 1;
                // FAKE_ACP_LOSE: sessions that cannot be loaded later.
                let prefix = if std::env::var_os("FAKE_ACP_LOSE").is_some() {
                    "lost-"
                } else {
                    ""
                };
                session = format!("{prefix}fake-{}-{n_sessions}", std::process::id());
                out(json!({ "jsonrpc": "2.0", "id": id, "result": {
                    "sessionId": session,
                    "models": { "currentModelId": "fake-1", "availableModels": [
                        { "modelId": "fake-1", "name": "Fake 1" },
                        { "modelId": "fake-2", "name": "Fake 2" }] },
                }}));
            }
            Some("session/load") => {
                let sid = params["sessionId"].as_str().unwrap_or_default().to_owned();
                if sid.starts_with("lost") {
                    out(json!({ "jsonrpc": "2.0", "id": id, "error": {
                        "code": -32603, "message": "Path not found.",
                        "data": { "code": "FS_NOT_FOUND" } }}));
                    continue;
                }
                session = sid;
                update(
                    &session,
                    json!({ "sessionUpdate": "user_message_chunk",
                    "content": { "type": "text", "text": "earlier" } }),
                );
                update(
                    &session,
                    json!({ "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": "replayed" } }),
                );
                out(json!({ "jsonrpc": "2.0", "id": id, "result": {} }));
            }
            Some("session/set_model") => out(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
            Some("session/prompt") => {
                let text = params
                    .pointer("/prompt/0/text")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let mut t = Turn {
                    rpc_id: id,
                    waiting: None,
                    sleeping: false,
                };
                if text.contains("limit") {
                    out(json!({ "jsonrpc": "2.0", "id": t.rpc_id, "error": {
                        "code": -32603, "message": "RESOURCE_EXHAUSTED: quota exceeded" }}));
                } else if text.contains("write") {
                    let path = cwd.join("hello.txt").display().to_string();
                    update(
                        &session,
                        json!({ "sessionUpdate": "tool_call", "toolCallId": "call-1",
                        "title": "write", "kind": "edit", "status": "pending",
                        "rawInput": { "file_path": path, "content": "hi" } }),
                    );
                    next_req += 1;
                    out(
                        json!({ "jsonrpc": "2.0", "id": next_req, "method": "session/request_permission",
                        "params": { "sessionId": session,
                            "toolCall": { "toolCallId": "call-1", "kind": "edit", "title": format!("Write `{path}`"),
                                "rawInput": { "file_path": path, "content": "hi" } },
                            "options": [
                                { "optionId": "allow-session", "name": "Always", "kind": "allow_always" },
                                { "optionId": "allow-once", "name": "Yes", "kind": "allow_once" },
                                { "optionId": "reject-once", "name": "No", "kind": "reject_once" }] } }),
                    );
                    t.waiting = Some((next_req, path));
                    turn = Some(t);
                } else if text.contains("sleep") {
                    update(
                        &session,
                        json!({ "sessionUpdate": "tool_call", "toolCallId": "call-2",
                        "title": "Execute `sleep 30`", "kind": "execute", "status": "in_progress",
                        "rawInput": { "command": "sleep 30" } }),
                    );
                    t.sleeping = true;
                    turn = Some(t);
                } else {
                    for chunk in ["hi", " there"] {
                        update(
                            &session,
                            json!({ "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": chunk } }),
                        );
                    }
                    end(t, "end_turn");
                }
            }
            Some("session/cancel") => {
                if let Some(t) = turn.take() {
                    if t.sleeping {
                        update(
                            &session,
                            json!({ "sessionUpdate": "tool_call_update",
                            "toolCallId": "call-2", "status": "failed" }),
                        );
                    }
                    end(t, "cancelled");
                }
            }
            None if m.get("result").is_some() => {
                // An answer to our permission request.
                let Some(mut t) = turn.take() else { continue };
                let Some((rid, path)) = t.waiting.take() else {
                    turn = Some(t);
                    continue;
                };
                if m["id"].as_u64() != Some(rid) {
                    t.waiting = Some((rid, path));
                    turn = Some(t);
                    continue;
                }
                let outcome = &m["result"]["outcome"];
                if outcome["outcome"] == "cancelled" {
                    // Wait for session/cancel to end the turn.
                    turn = Some(t);
                    continue;
                }
                let chosen = outcome["optionId"].as_str().unwrap_or_default();
                if chosen.starts_with("allow") {
                    let _ = std::fs::write(&path, "hi");
                    update(
                        &session,
                        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "call-1",
                        "status": "completed",
                        "content": [{ "type": "diff", "path": path, "oldText": null, "newText": "hi" }] }),
                    );
                    update(
                        &session,
                        json!({ "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": format!("wrote ({chosen})") } }),
                    );
                } else {
                    update(
                        &session,
                        json!({ "sessionUpdate": "tool_call_update", "toolCallId": "call-1",
                        "status": "failed" }),
                    );
                }
                end(t, "end_turn");
            }
            Some(_) if !id.is_null() => out(json!({ "jsonrpc": "2.0", "id": id, "error": {
                "code": -32601, "message": "method not found" }})),
            _ => {}
        }
    }
}
