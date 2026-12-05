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
//! `FAKE_CODEX_LOG=<file>` appends a `{"spawn":…}` line per process and every stdin line.

use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{BufRead, Write};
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
}

#[derive(Default)]
struct Shared {
    threads: HashMap<String, ThreadState>,
    /// Our server-request id → the turn waiting for its answer.
    waiting: HashMap<u64, Sender<Value>>,
}

struct Fake {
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
        match method {
            "initialize" => ok(
                json!({ "userAgent": "auriga/0.167.0 (fake)", "codexHome": "/tmp/fake-codex", "platformFamily": "unix", "platformOs": "macos" }),
            ),
            "initialized" => {}
            "account/read" => ok(
                json!({ "account": { "type": "chatgpt", "email": "user@example.com", "planType": "plus", "workspaceName": null }, "requiresOpenaiAuth": true }),
            ),
            "model/list" => ok(json!({ "data": [{ "id": "fake-model", "hidden": false }] })),
            "account/rateLimits/read" => ok(
                json!({ "rateLimits": { "limitId": "codex", "primary": { "usedPercent": 42, "windowDurationMins": 10080, "resetsAt": 1796899482 }, "secondary": null } }),
            ),
            "thread/start" | "thread/resume" => {
                if method == "thread/resume"
                    && std::env::var("FAKE_CODEX_LOSE_RESUME").as_deref() == Ok("1")
                {
                    return err(format!("no rollout found for thread id {thread_id}"));
                }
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
            "thread/unsubscribe" => ok(json!({ "status": "unsubscribed" })),
            "turn/start" => {
                let text = p
                    .pointer("/input/0/text")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let turn = self.id("turn");
                {
                    let mut s = lock(self);
                    let Some(t) = s.threads.get_mut(&thread_id) else {
                        drop(s);
                        return err(format!("thread not found: {thread_id}"));
                    };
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
                if method == "turn/steer" {
                    let text = p
                        .pointer("/input/0/text")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    t.steered.push(text);
                    let turn = t.turn.clone();
                    drop(s);
                    ok(json!({ "turnId": turn }));
                } else {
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
        let _ = writeln!(
            f,
            "{}",
            json!({ "spawn": std::process::id(), "api_key": keys, "codex_home": std::env::var("CODEX_HOME").ok() })
        );
    }
    let fake = Arc::new(Fake {
        shared: Mutex::default(),
        next: AtomicU64::new(1),
        req: AtomicU64::new(0),
    });
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        if let Some(f) = &mut log {
            let _ = writeln!(f, "{line}");
        }
        let Ok(m) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        fake.handle(m);
    }
}
