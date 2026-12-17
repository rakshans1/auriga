//! A stand-in for `codex app-server` used by tests. It speaks the JSON-RPC shapes of codex-cli
//! 0.167.0 (see fixtures/codex/0.167.0), serves several threads at once, and behaves according
//! to keywords in the turn's input:
//!
//! - `write`: a fileChange item and `item/fileChange/requestApproval`; on accept writes
//!   `hello.txt` (`hi`) in the thread's cwd.
//! - `run <cmd>`: a commandExecution item and `item/commandExecution/requestApproval`.
//! - `slow`: streams message deltas until interrupted; a steer is echoed at the end.
//! - `question`: `item/tool/requestUserInput`, echoes the answer.
//! - `limit`: fails the turn with `usageLimitExceeded` after a 100% rate-limit update.
//! - anything else: replies `echo: <text>`.
//!
//! `thread/resume` with `FAKE_CODEX_LOSE_RESUME=1` fails like a missing rollout.
//! `FAKE_CODEX_THREAD=<file>` opts into one persisted synthetic thread per fixture. Seed the
//! file with a thread/resume result, or leave it absent for thread/start. Use an isolated
//! HOME and CODEX_HOME. An optional `resume` object overrides the result after thread/read.
//! `FAKE_CODEX_READ_ONLY=1` reports read-only permissions on a fresh persisted thread
//! and appends matching turn contexts. Persisted turns include task markers and messages.
//! `FAKE_CODEX_CORRUPT_REPLY=1` saves a different reply than it streamed.
//! `FAKE_CODEX_ABORT=missing|wrong|crash` corrupts or prevents an interrupted turn's evidence.
//! `FAKE_CODEX_STEER=wrong|error` returns a mismatched ID or an error after accepting input.
//! `FAKE_CODEX_FAIL_UNSUBSCRIBE=1` simulates a failed detach.
//! `FAKE_CODEX_GATE=<unix socket>` pauses resume and unsubscribe until the test
//! acknowledges the method name with a byte.
//! `FAKE_CODEX_LOG=<file>` appends a `{"spawn":…}` line per process and every stdin line.

use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{BufRead, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
struct ThreadState {
    cwd: String,
    turn: Option<String>,
    interrupted: bool,
    steered: Vec<String>,
    tokens: u64,
    inputs: Vec<String>,
    reply: String,
}

#[derive(Default)]
struct Shared {
    threads: HashMap<String, ThreadState>,
    /// Our server-request id → the turn waiting for its answer.
    waiting: HashMap<u64, Sender<Value>>,
}

fn codex_home() -> PathBuf {
    std::env::var_os("CODEX_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(".codex")
        })
}

fn read_fixture(path: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

// Only write to a matching synthetic session under the test's isolated Codex home.
fn append_rollout(state: &Value, turn: &str, inputs: &[String], reply: &str, status: &str) {
    let thread = &state["thread"];
    let path = Path::new(thread["path"].as_str().expect("synthetic rollout"));
    assert!(path.starts_with(codex_home().join("sessions")));
    assert_eq!(path.canonicalize().unwrap(), path);
    assert_eq!(path.extension().unwrap(), "jsonl");
    let mut output = std::fs::OpenOptions::new()
        .read(true)
        .append(true)
        .open(path)
        .unwrap();
    let line = std::io::BufReader::new(&output)
        .lines()
        .next()
        .unwrap()
        .unwrap();
    let meta: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(meta["type"], "session_meta");
    assert_eq!(meta["payload"]["id"], thread["id"]);
    assert_eq!(meta["payload"]["cwd"], thread["cwd"]);

    let event = |payload: Value| json!({"type":"event_msg", "payload":payload});
    writeln!(
        output,
        "{}",
        event(json!({"type":"task_started","turn_id":turn}))
    )
    .unwrap();
    if std::env::var("FAKE_CODEX_READ_ONLY").as_deref() == Ok("1")
        && state["sandbox"]["type"] == "readOnly"
        && state["sandbox"]["networkAccess"] == false
        && state["approvalPolicy"] == "on-request"
        && state["approvalsReviewer"] == "user"
    {
        let context = json!({"type":"turn_context","payload":{
            "turn_id":turn,"cwd":thread["cwd"],"model":state["model"],"effort":state["reasoningEffort"],
            "approval_policy":"on-request","approvals_reviewer":"user",
            "sandbox_policy":{"type":"read-only","network_access":false}
        }});
        writeln!(output, "{context}").unwrap();
    }
    for input in inputs {
        writeln!(
            output,
            "{}",
            event(json!({"type":"user_message","message":input}))
        )
        .unwrap();
    }
    if !reply.is_empty() {
        writeln!(
            output,
            "{}",
            event(json!({"type":"agent_message","message":reply}))
        )
        .unwrap();
    }
    let terminal = if status == "interrupted" {
        let id = match std::env::var("FAKE_CODEX_ABORT").as_deref() {
            Ok("missing") => return,
            Ok("wrong") => "another-turn",
            _ => turn,
        };
        json!({"type":"turn_aborted","turn_id":id,"reason":"interrupted"})
    } else {
        json!({"type":"task_complete","turn_id":turn,"last_agent_message":reply})
    };
    writeln!(output, "{}", event(terminal)).unwrap();
}

struct Fake {
    fixture: Option<PathBuf>,
    shared: Mutex<Shared>,
    next: AtomicU64,
    req: AtomicU64,
}

fn out(v: Value) {
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "{v}");
    let _ = o.flush();
}

fn notify(method: &str, params: Value) {
    out(json!({ "method": method, "params": params }));
}

fn lock(f: &Fake) -> std::sync::MutexGuard<'_, Shared> {
    f.shared.lock().unwrap_or_else(|e| e.into_inner())
}

impl Fake {
    fn id(&self, prefix: &str) -> String {
        format!(
            "{prefix}{:08}-0000-7000-8000-{:012}",
            self.next.fetch_add(1, Ordering::Relaxed),
            std::process::id()
        )
    }

    // Use a one-turn page to force the caller to fetch and validate later pages.
    fn fixture_request(&self, path: &Path, method: &str, p: &Value) -> Result<Value, String> {
        if method == "thread/start" {
            let tid = self.id("");
            let dir = codex_home().join("sessions");
            let rollout = dir.join(format!("rollout-{tid}.jsonl"));
            let mut result = json!({
                "thread": { "id": tid, "cwd": p["cwd"], "path": rollout,
                    "status": {"type":"idle"}, "turns": [] },
                "model": p["model"].as_str().unwrap_or("fake-model"),
                "reasoningEffort": p["config"]["model_reasoning_effort"].as_str().unwrap_or("high"),
                "cwd": p["cwd"]
            });
            if std::env::var("FAKE_CODEX_READ_ONLY").as_deref() == Ok("1") {
                result["sandbox"] = json!({"type":"readOnly","networkAccess":false});
                result["approvalPolicy"] = json!("on-request");
                result["approvalsReviewer"] = json!("user");
            }
            let mut state = std::fs::File::create_new(path).map_err(|e| e.to_string())?;
            std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
            let mut file = std::fs::File::create_new(rollout).map_err(|e| e.to_string())?;
            writeln!(
                file,
                "{}",
                json!({"type":"session_meta","payload":{"id":tid,"cwd":p["cwd"]}})
            )
            .map_err(|e| e.to_string())?;
            writeln!(state, "{result}").map_err(|e| e.to_string())?;
            return Ok(result);
        }
        let mut result = read_fixture(path)
            .filter(|r| r["thread"]["id"] == p["threadId"])
            .ok_or_else(|| format!("no rollout found for thread id {}", p["threadId"]))?;
        if method == "thread/turns/list" {
            let i = p["cursor"]
                .as_str()
                .unwrap_or("0")
                .parse::<usize>()
                .map_err(|e| e.to_string())?;
            let turns = result["thread"]["turns"]
                .as_array()
                .ok_or("missing turns")?;
            let turn = turns.get(i).ok_or("invalid cursor")?;
            return Ok(
                json!({"data":[turn], "nextCursor":(i+1<turns.len()).then(|| (i+1).to_string())}),
            );
        }
        if method == "thread/resume" {
            if let Some(resume) = result.get("resume") {
                result = resume.clone();
            }
            if result["thread"]["status"]["type"] == "notLoaded" {
                result["thread"]["status"]["type"] = json!("idle");
            }
        }
        if result["thread"]["historyMode"] == "paginated" {
            result["thread"]["turns"] = json!([]);
        }
        if method == "thread/read" {
            return Ok(json!({"thread":result["thread"]}));
        }
        if result["cwd"].is_null() {
            result["cwd"] = result["thread"]["cwd"].clone();
        }
        Ok(result)
    }

    /// Send a server request and wait for its answer (or an interrupt).
    fn ask(&self, thread: &str, method: &str, params: Value) -> Option<Value> {
        let id = self.req.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = channel();
        lock(self).waiting.insert(id, tx);
        out(json!({ "id": id, "method": method, "params": params }));
        loop {
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(v) => {
                    notify(
                        "serverRequest/resolved",
                        json!({ "threadId": thread, "requestId": id }),
                    );
                    return Some(v);
                }
                Err(_) if self.interrupted(thread) => {
                    lock(self).waiting.remove(&id);
                    notify(
                        "serverRequest/resolved",
                        json!({ "threadId": thread, "requestId": id }),
                    );
                    return None;
                }
                Err(_) => {}
            }
        }
    }

    fn interrupted(&self, thread: &str) -> bool {
        lock(self)
            .threads
            .get(thread)
            .is_some_and(|t| t.interrupted)
    }

    fn message(&self, thread: &str, turn: &str, text: &str) {
        lock(self).threads.get_mut(thread).expect("thread").reply = text.into();
        let id = self.id("msg_");
        let item = |t: &str| json!({ "type": "agentMessage", "id": id, "text": t, "phase": "final_answer", "memoryCitation": null, "delivery": null, "questions": null });
        notify(
            "item/started",
            json!({ "item": item(""), "threadId": thread, "turnId": turn, "startedAtMs": 0 }),
        );
        for chunk in text.split_inclusive(' ') {
            notify(
                "item/agentMessage/delta",
                json!({ "threadId": thread, "turnId": turn, "itemId": id, "delta": chunk }),
            );
        }
        notify(
            "item/completed",
            json!({ "item": item(text), "threadId": thread, "turnId": turn, "completedAtMs": 0 }),
        );
    }

    fn finish(&self, thread: &str, turn: &str, status: &str, error: Value) {
        let total = {
            let mut s = lock(self);
            let t = s.threads.get_mut(thread).expect("thread");
            if let Some(path) = &self.fixture
                && let Some(mut state) = read_fixture(path)
                && state["thread"]["id"] == thread
                && let Some(turns) = state["thread"]["turns"].as_array_mut()
            {
                let reply = if std::env::var("FAKE_CODEX_CORRUPT_REPLY").as_deref() == Ok("1") {
                    "substituted response"
                } else {
                    &t.reply
                };
                let mut items: Vec<_> = t.inputs.iter().map(|text| {
                    json!({"type":"userMessage","content":[{"type":"text","text":text}]})
                }).collect();
                if !reply.is_empty() {
                    items.push(json!({"type":"agentMessage","text":reply}));
                }
                turns.push(json!({
                    "id":turn, "status":status, "itemsView":"full", "items":items
                }));
                append_rollout(&state, turn, &t.inputs, reply, status);
                std::fs::write(path, state.to_string()).expect("write synthetic thread");
            }
            t.tokens += 100;
            t.turn = None;
            t.interrupted = false;
            t.tokens
        };
        let usage = |n: u64| json!({ "totalTokens": n + 10, "inputTokens": n, "cachedInputTokens": n / 2, "cacheWriteInputTokens": 0, "outputTokens": 10, "reasoningOutputTokens": 0 });
        notify(
            "thread/tokenUsage/updated",
            json!({ "threadId": thread, "turnId": turn, "tokenUsage": { "total": usage(total), "last": usage(100), "modelContextWindow": 1000 } }),
        );
        notify(
            "turn/completed",
            json!({ "threadId": thread, "turn": { "id": turn, "rootTurnId": turn, "items": [], "itemsView": "notLoaded", "status": status, "error": error, "startedAt": null, "completedAt": null, "durationMs": 42 } }),
        );
    }

    fn run_turn(self: Arc<Self>, thread: String, turn: String, text: String) {
        let cwd = lock(&self).threads[&thread].cwd.clone();
        notify(
            "turn/started",
            json!({ "threadId": thread, "turn": { "id": turn, "items": [], "status": "inProgress", "error": null } }),
        );
        let rl = |pct: u64| json!({ "rateLimits": { "limitId": "codex", "limitName": null, "primary": { "usedPercent": pct, "windowDurationMins": 10080, "resetsAt": 1796899482 }, "secondary": null, "credits": null, "planType": "plus", "rateLimitReachedType": null } });
        notify("account/rateLimits/updated", rl(42));
        if text.contains("limit") {
            notify("account/rateLimits/updated", rl(100));
            let error = json!({ "message": "You've hit your usage limit. Try again later.", "codexErrorInfo": "usageLimitExceeded", "additionalDetails": null });
            notify(
                "error",
                json!({ "error": error, "willRetry": false, "threadId": thread, "turnId": turn }),
            );
            return self.finish(&thread, &turn, "failed", error);
        }
        if text.contains("write") {
            let item_id = self.id("call_");
            let path = format!("{cwd}/hello.txt");
            let item = |status: &str| json!({ "type": "fileChange", "id": item_id, "changes": [{ "path": path, "kind": { "type": "add" }, "diff": "hi\n" }], "status": status });
            notify(
                "item/started",
                json!({ "item": item("inProgress"), "threadId": thread, "turnId": turn, "startedAtMs": 0 }),
            );
            let answer = self.ask(
                &thread,
                "item/fileChange/requestApproval",
                json!({ "threadId": thread, "turnId": turn, "itemId": item_id, "startedAtMs": 0, "reason": null, "grantRoot": null }),
            );
            let decision = answer
                .as_ref()
                .and_then(|a| a["decision"].as_str())
                .unwrap_or("cancel")
                .to_owned();
            let ok = decision.starts_with("accept");
            if ok {
                let _ = std::fs::write(&path, "hi\n");
            }
            notify(
                "item/completed",
                json!({ "item": item(if ok { "completed" } else { "declined" }), "threadId": thread, "turnId": turn, "completedAtMs": 0 }),
            );
            if decision == "cancel" || self.interrupted(&thread) {
                return self.finish(&thread, &turn, "interrupted", Value::Null);
            }
            self.message(
                &thread,
                &turn,
                if ok { "created hello.txt" } else { "refused" },
            );
            return self.finish(&thread, &turn, "completed", Value::Null);
        }
        if let Some(cmd) = text.strip_prefix("run ") {
            let item_id = self.id("exec-");
            let wrapped = format!("/bin/zsh -lc '{cmd}'");
            let item = |status: &str, out: Value, code: Value| json!({ "type": "commandExecution", "id": item_id, "command": wrapped, "cwd": cwd, "processId": null, "source": "agent", "status": status, "commandActions": [{ "type": "unknown", "command": cmd }], "aggregatedOutput": out, "exitCode": code, "durationMs": null });
            notify(
                "item/started",
                json!({ "item": item("inProgress", Value::Null, Value::Null), "threadId": thread, "turnId": turn, "startedAtMs": 0 }),
            );
            let answer = self.ask(
                &thread,
                "item/commandExecution/requestApproval",
                json!({ "kind": "command", "threadId": thread, "turnId": turn, "itemId": item_id, "startedAtMs": 0, "environmentId": "local", "command": wrapped, "cwd": cwd, "commandActions": [{ "type": "unknown", "command": cmd }], "proposedExecpolicyAmendment": cmd.split(' ').collect::<Vec<_>>(), "availableDecisions": ["accept", "cancel"] }),
            );
            let decision = answer
                .as_ref()
                .and_then(|a| a["decision"].as_str())
                .unwrap_or("cancel")
                .to_owned();
            if decision == "accept" {
                notify(
                    "item/commandExecution/outputDelta",
                    json!({ "threadId": thread, "turnId": turn, "itemId": item_id, "delta": "ran\n" }),
                );
                notify(
                    "item/completed",
                    json!({ "item": item("completed", json!("ran\n"), json!(0)), "threadId": thread, "turnId": turn, "completedAtMs": 0 }),
                );
            } else {
                notify(
                    "item/completed",
                    json!({ "item": item("declined", Value::Null, Value::Null), "threadId": thread, "turnId": turn, "completedAtMs": 0 }),
                );
            }
            if decision == "cancel" || self.interrupted(&thread) {
                return self.finish(&thread, &turn, "interrupted", Value::Null);
            }
            self.message(&thread, &turn, &format!("{decision}: {cmd}"));
            return self.finish(&thread, &turn, "completed", Value::Null);
        }
        if text.contains("question") {
            let answer = self.ask(
                &thread,
                "item/tool/requestUserInput",
                json!({ "threadId": thread, "turnId": turn, "itemId": "ask_1", "isBlocking": true, "autoResolutionMs": null, "questions": [{ "id": "color", "header": "Color", "question": "Which color?", "isOther": false, "isSecret": false, "options": [{ "label": "Blue", "description": "" }, { "label": "Red", "description": "" }] }] }),
            );
            let picked = answer
                .as_ref()
                .and_then(|a| a.pointer("/answers/color/answers/0"))
                .and_then(Value::as_str)
                .unwrap_or("nothing")
                .to_owned();
            self.message(&thread, &turn, &format!("answer: {picked}"));
            return self.finish(&thread, &turn, "completed", Value::Null);
        }
        if text.contains("slow") {
            let id = self.id("msg_");
            notify(
                "item/started",
                json!({ "item": { "type": "agentMessage", "id": id, "text": "" }, "threadId": thread, "turnId": turn, "startedAtMs": 0 }),
            );
            for _ in 0..200 {
                if self.interrupted(&thread) {
                    return self.finish(&thread, &turn, "interrupted", Value::Null);
                }
                notify(
                    "item/agentMessage/delta",
                    json!({ "threadId": thread, "turnId": turn, "itemId": id, "delta": "." }),
                );
                std::thread::sleep(Duration::from_millis(50));
                let steered = std::mem::take(
                    &mut lock(&self)
                        .threads
                        .get_mut(&thread)
                        .expect("thread")
                        .steered,
                );
                if !steered.is_empty() {
                    let text = format!("steered: {}", steered.join(" "));
                    lock(&self)
                        .threads
                        .get_mut(&thread)
                        .expect("thread")
                        .reply
                        .clone_from(&text);
                    notify(
                        "item/completed",
                        json!({ "item": { "type": "agentMessage", "id": id, "text": text }, "threadId": thread, "turnId": turn, "completedAtMs": 0 }),
                    );
                    return self.finish(&thread, &turn, "completed", Value::Null);
                }
            }
            return self.finish(&thread, &turn, "completed", Value::Null);
        }
        self.message(&thread, &turn, &format!("echo: {text}"));
        self.finish(&thread, &turn, "completed", Value::Null)
    }

    fn handle(self: &Arc<Self>, m: Value) {
        let Some(method) = m["method"].as_str() else {
            // An answer to one of our requests.
            if let Some(id) = m["id"].as_u64()
                && let Some(tx) = lock(self).waiting.remove(&id)
            {
                let _ = tx.send(m.get("result").cloned().unwrap_or(Value::Null));
            }
            return;
        };
        let id = m["id"].clone();
        let p = &m["params"];
        let ok = |result: Value| out(json!({ "id": id, "result": result }));
        let err =
            |msg: String| out(json!({ "id": id, "error": { "code": -32600, "message": msg } }));
        let thread_id = p["threadId"].as_str().unwrap_or_default().to_owned();
        if matches!(method, "thread/resume" | "thread/unsubscribe")
            && let Some(path) = std::env::var_os("FAKE_CODEX_GATE")
        {
            let mut gate = std::os::unix::net::UnixStream::connect(path).expect("test gate");
            gate.write_all(method.as_bytes()).unwrap();
            gate.read_exact(&mut [0]).expect("test acknowledgement");
        }
        match method {
            "initialize" => ok(
                json!({ "userAgent": "auriga/0.167.0 (fake)", "codexHome": codex_home(), "platformFamily": "unix", "platformOs": "macos" }),
            ),
            "initialized" => {}
            "account/read" => ok(
                json!({ "account": { "type": "chatgpt", "email": "user@example.com", "planType": "plus", "workspaceName": null }, "requiresOpenaiAuth": true }),
            ),
            "model/list" => ok(json!({ "data": [{ "id": "fake-model", "hidden": false }] })),
            "account/rateLimits/read" => ok(
                json!({ "rateLimits": { "limitId": "codex", "primary": { "usedPercent": 42, "windowDurationMins": 10080, "resetsAt": 1796899482 }, "secondary": null } }),
            ),
            "thread/resume" if std::env::var("FAKE_CODEX_LOSE_RESUME").as_deref() == Ok("1") => {
                err(format!("no rollout found for thread id {thread_id}"))
            }
            "thread/read" | "thread/turns/list" | "thread/start" | "thread/resume"
                if self.fixture.is_some() =>
            {
                let result = match self.fixture_request(self.fixture.as_ref().unwrap(), method, p) {
                    Ok(r) => r,
                    Err(e) => return err(e),
                };
                if matches!(method, "thread/resume" | "thread/start")
                    && let Some(tid) = result["thread"]["id"].as_str()
                {
                    lock(self).threads.entry(tid.into()).or_default().cwd =
                        result["cwd"].as_str().unwrap_or_default().into();
                    notify("thread/started", json!({"thread": result["thread"]}));
                }
                ok(result);
            }
            "thread/start" | "thread/resume" => {
                let tid = if method == "thread/start" {
                    self.id("thr")
                } else {
                    thread_id
                };
                let cwd = p["cwd"].as_str().unwrap_or("/tmp").to_owned();
                lock(self).threads.entry(tid.clone()).or_default().cwd = cwd.clone();
                let thread = json!({ "id": tid, "sessionId": tid, "preview": "", "cwd": cwd, "status": { "type": "idle" } });
                notify("thread/started", json!({ "thread": thread }));
                ok(
                    json!({ "thread": thread, "model": "fake-model", "modelProvider": "openai", "cwd": cwd, "approvalPolicy": p["approvalPolicy"], "sandbox": { "type": "workspaceWrite" } }),
                );
            }
            "thread/unsubscribe"
                if std::env::var("FAKE_CODEX_FAIL_UNSUBSCRIBE").as_deref() == Ok("1") =>
            {
                err("unsubscribe failed".into())
            }
            "thread/unsubscribe" => ok(json!({ "status": "unsubscribed" })),
            "turn/start" => {
                let text = p
                    .pointer("/input/0/text")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                // A process ID can be reused after a cold restart.
                let mut turn = self.id("turn");
                if let Some(saved) = self.fixture.as_deref().and_then(read_fixture)
                    && let Some(turns) = saved["thread"]["turns"].as_array()
                {
                    while turns.iter().any(|t| t["id"] == turn) {
                        turn = self.id("turn");
                    }
                }
                {
                    let mut s = lock(self);
                    let Some(t) = s.threads.get_mut(&thread_id) else {
                        drop(s);
                        return err(format!("thread not found: {thread_id}"));
                    };
                    t.inputs = vec![text.clone()];
                    t.steered.clear();
                    t.reply.clear();
                    t.turn = Some(turn.clone());
                    t.interrupted = false;
                }
                ok(
                    json!({ "turn": { "id": turn, "items": [], "status": "inProgress", "error": null } }),
                );
                let me = self.clone();
                std::thread::spawn(move || me.run_turn(thread_id, turn, text));
            }
            "turn/steer" | "turn/interrupt" => {
                let mut s = lock(self);
                let active = s.threads.get_mut(&thread_id).filter(|t| t.turn.is_some());
                let Some(t) = active else {
                    drop(s);
                    let what = if method == "turn/steer" {
                        "steer"
                    } else {
                        "interrupt"
                    };
                    return err(format!("no active turn to {what}"));
                };
                let expected = if method == "turn/steer" {
                    "expectedTurnId"
                } else {
                    "turnId"
                };
                if p[expected].as_str() != t.turn.as_deref() {
                    return err("stale native turn ID".into());
                }
                if method == "turn/steer" {
                    let text = p
                        .pointer("/input/0/text")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    t.inputs.push(text.clone());
                    t.steered.push(text);
                    if std::env::var("FAKE_CODEX_STEER").as_deref() == Ok("error") {
                        drop(s);
                        return err("uncertain steer".into());
                    }
                    let turn = if std::env::var("FAKE_CODEX_STEER").as_deref() == Ok("wrong") {
                        Some("another-turn".to_owned())
                    } else {
                        t.turn.clone()
                    };
                    drop(s);
                    ok(json!({ "turnId": turn }));
                } else {
                    if std::env::var("FAKE_CODEX_ABORT").as_deref() == Ok("crash") {
                        ok(json!({}));
                        std::process::exit(2);
                    }
                    t.interrupted = true;
                    drop(s);
                    ok(json!({}));
                }
            }
            other => err(format!("unknown method {other}")),
        }
    }
}

fn main() {
    let mut log = std::env::var("FAKE_CODEX_LOG").ok().and_then(|p| {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .ok()
    });
    if let Some(f) = &mut log {
        let keys = std::env::vars().any(|(k, _)| k.ends_with("_API_KEY"));
        let spawn = json!({ "spawn": std::process::id(), "api_key": keys, "codex_home": std::env::var("CODEX_HOME").ok() });
        let _ = f.write_all(format!("{spawn}\n").as_bytes());
    }
    let fake = Arc::new(Fake {
        fixture: std::env::var_os("FAKE_CODEX_THREAD").map(PathBuf::from),
        shared: Mutex::default(),
        next: AtomicU64::new(1),
        req: AtomicU64::new(0),
    });
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        if let Some(f) = &mut log {
            // A strict detach can kill the process between writes. Append the newline in the same write.
            let _ = f.write_all(format!("{line}\n").as_bytes());
        }
        let Ok(m) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        fake.handle(m);
    }
}
