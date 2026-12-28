//! A stand-in for `claude -p --input-format stream-json …` used by tests. It speaks the same
//! stream-json and control protocol shapes as claude 2.1.322 (see fixtures/claude/2.1.322)
//! and behaves according to keywords in the user's message:
//!
//! - `approve`: asks permission for a Write; on allow writes `hello.txt` in cwd.
//! - `slow`: streams text slowly until interrupted.
//! - `ask`: asks an AskUserQuestion question and echoes the answer.
//! - `background`: starts a background task, ends the turn, and begins a turn by itself when the
//!   task finishes 400 ms later.
//! - `/clear`: goes on in a new session with the same process, as claude 2.1.358 does.
//!   `FAKE_CLAUDE_CLEAR=keep` stays in the old one, `=exit` ends the process instead, `=ask` has
//!   background work ask permission and never answers, `=own` runs a turn of its own first, and a number
//!   answers that many milliseconds late, also after stdin closed.
//! - `mode <mode>`: goes to that permission mode by itself
//! - anything else: replies `echo: <text>`.
//!
//! `--resume <id>` with `FAKE_CLAUDE_LOSE_RESUME=1` fails like a missing conversation.
//! `FAKE_CLAUDE_OTHER_ID=1` answers with another session id than the resumed one.
//! `FAKE_CLAUDE_NOTE=1` keeps `$HOME/.claude/sessions/<pid>.json` with the open session.
//! `FAKE_CLAUDE_SETTING=late` confirms a changed setting only when the next message arrives, `=other`
//! confirms the permission mode `default` whatever was asked, `=refuse` refuses every permission mode.
//! `FAKE_CLAUDE_CLEAR=<how>:<mode>` goes to that mode by itself: with `/clear`, with `turn` as
//! `<how>` when the next turn begins, with `again` both times. `status` reports it before the new conversation too,
//! `after` only after that has begun.
//! `FAKE_CLAUDE_LOG=<file>` appends every stdin line.

use serde_json::{Value, json};
use std::io::{BufRead, Write};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::{Duration, Instant};

struct Fake {
    session: String,
    rx: Receiver<Value>,
    n: u64,
    log: Option<std::fs::File>,
    /// When the background task finishes.
    due: Option<Instant>,
    mode: String,
    bypass: bool,
    /// The mode it goes to by itself with its next turn.
    then_mode: Option<String>,
    /// A confirmation that is held back.
    late: Option<(String, Value)>,
}

fn out(v: Value) {
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "{v}");
    let _ = o.flush();
}

impl Fake {
    fn uuid(&mut self) -> String {
        self.n += 1;
        format!("00000000-0000-4000-8000-{:012}", self.n)
    }

    fn next(&mut self, timeout: Option<Duration>) -> Option<Value> {
        let v = match timeout {
            Some(t) => match self.rx.recv_timeout(t) {
                Ok(v) => v,
                Err(RecvTimeoutError::Timeout) => return Some(Value::Null),
                Err(RecvTimeoutError::Disconnected) => return None,
            },
            None => self.rx.recv().ok()?,
        };
        if let Some(f) = &mut self.log {
            let _ = writeln!(f, "{v}");
        }
        if let Some((id, response)) = self.late.take() {
            self.control_ok(&id, response);
        }
        Some(v)
    }

    fn control_ok(&self, id: &str, response: Value) {
        out(
            json!({"type":"control_response","response":{"subtype":"success","request_id":id,"response":response}}),
        );
    }

    fn confirm(&mut self, id: &str, mut response: Value) {
        match std::env::var("FAKE_CLAUDE_SETTING").as_deref() {
            Ok("late") => self.late = Some((id.to_owned(), response)),
            Ok("other") if response.get("mode").is_some() => {
                self.mode = "default".into();
                response["mode"] = json!(self.mode);
                self.control_ok(id, response);
            }
            _ => self.control_ok(id, response),
        }
    }

    /// Handle a control request that is not a permission answer. Returns true on interrupt.
    fn control(&mut self, m: &Value) -> bool {
        let id = m["request_id"].as_str().unwrap_or_default().to_owned();
        match m["request"]["subtype"].as_str() {
            Some("initialize") => self.control_ok(
                &id,
                json!({"account":{"email":"fake@example.com","subscriptionType":"Fake Max","apiProvider":"firstParty"},
                       "models":[{"value":"default"},{"value":"haiku"}],"claude_code_version":"0.0.0-fake"}),
            ),
            Some("interrupt") => {
                self.control_ok(&id, json!({"still_queued":[]}));
                return true;
            }
            Some("set_permission_mode")
                if std::env::var("FAKE_CLAUDE_SETTING").as_deref() == Ok("refuse") =>
            {
                self.control_err(&id, "refused");
            }
            Some("set_permission_mode") => {
                let mode = m["request"]["mode"].as_str().unwrap_or_default().to_owned();
                if mode == "bypassPermissions" && !self.bypass {
                    self.control_err(&id, "bypass_not_launched");
                } else {
                    self.mode = mode;
                    self.confirm(&id, json!({"mode": self.mode}));
                    self.status();
                }
            }
            Some("set_model") if m["request"]["model"] == "no-such-model" => {
                self.control_err(&id, "not_found")
            }
            Some("set_model") => self.confirm(&id, json!({"model": m["request"]["model"]})),
            Some("apply_flag_settings") => self.confirm(&id, json!({})),
            _ => self.control_err(&id, "unsupported"),
        }
        false
    }

    fn control_err(&self, id: &str, error: &str) {
        out(
            json!({"type":"control_response","response":{"subtype":"error","request_id":id,"error":error}}),
        );
    }

    fn status(&self) {
        out(
            json!({"type":"system","subtype":"status","status":null,"permissionMode":self.mode,"session_id":self.session}),
        );
    }

    /// What claude records about its own process.
    fn note(&self) {
        let (Ok(_), Ok(home)) = (std::env::var("FAKE_CLAUDE_NOTE"), std::env::var("HOME")) else {
            return;
        };
        let pid = std::process::id();
        let start = std::process::Command::new("/bin/ps")
            .args(["-o", "lstart=", "-p", &pid.to_string()])
            .env("LC_ALL", "C")
            .env("TZ", "UTC")
            .output()
            .unwrap();
        let start = String::from_utf8_lossy(&start.stdout).trim().to_owned();
        let dir = std::path::Path::new(&home).join(".claude/sessions");
        std::fs::create_dir_all(&dir).unwrap();
        let note = json!({"pid":pid,"sessionId":self.session,"procStart":start});
        std::fs::write(dir.join(format!("{pid}.json")), note.to_string()).unwrap();
    }

    fn clear(&mut self, uuid: &str) {
        let how = std::env::var("FAKE_CLAUDE_CLEAR").unwrap_or_default();
        let (how, mode) = how.split_once(':').unwrap_or((&how, ""));
        if ["turn", "again"].contains(&how) {
            self.then_mode = Some(mode.to_owned());
        }
        if !["turn", "after"].contains(&how) && !mode.is_empty() {
            self.mode = mode.to_owned();
        }
        match how {
            "status" => self.status(),
            "keep" => {
                self.init();
                return self.result(uuid, true, "completed", "cannot clear now");
            }
            "exit" => std::process::exit(3),
            "ask" => {
                out(
                    json!({"type":"control_request","request_id":"perm-bg","request":{"subtype":"can_use_tool","tool_name":"Write","input":{},"tool_use_id":"toolu_bg"}}),
                );
                return;
            }
            "own" => self.own_turn(),
            _ => std::thread::sleep(Duration::from_millis(how.parse().unwrap_or(0))),
        }
        out(
            json!({"type":"conversation_reset","session_id":self.session,"new_conversation_id":"not-the-session","trigger":"clear","user_message_uuid":uuid}),
        );
        self.tasks(usize::from(self.due.is_some()));
        self.n += 1;
        self.session = format!("cleared-{}-{}", std::process::id(), self.n);
        self.note();
        self.init();
        if how == "after" {
            self.mode = mode.to_owned();
            self.status();
        }
        let u = self.uuid();
        out(
            json!({"type":"result","subtype":"success","is_error":false,"num_turns":0,"session_id":self.session,"total_cost_usd":0.001,"usage":{},"uuid":u,"result":""}),
        );
    }

    fn init(&mut self) {
        let u = self.uuid();
        out(
            json!({"type":"system","subtype":"init","cwd":".","session_id":self.session,"model":"fake-model","permissionMode":self.mode,"apiKeySource":"none","claude_code_version":"0.0.0-fake","uuid":u}),
        );
    }

    fn text(&mut self, msg: &str, text: &str) {
        let s = &self.session;
        out(
            json!({"type":"stream_event","event":{"type":"message_start","message":{"id":msg,"content":[]}},"session_id":s,"parent_tool_use_id":null,"api_message_id":msg}),
        );
        out(
            json!({"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}},"session_id":s,"parent_tool_use_id":null,"api_message_id":msg}),
        );
        out(
            json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}},"session_id":s,"parent_tool_use_id":null,"api_message_id":msg}),
        );
        out(
            json!({"type":"stream_event","event":{"type":"content_block_stop","index":0},"session_id":s,"parent_tool_use_id":null,"api_message_id":msg}),
        );
        out(
            json!({"type":"assistant","message":{"id":msg,"role":"assistant","content":[{"type":"text","text":text}]},"parent_tool_use_id":null,"session_id":s}),
        );
    }

    fn result(&mut self, uuid: &str, ok: bool, reason: &str, text: &str) {
        let u = self.uuid();
        let mut r = json!({"type":"result","subtype": if ok {"success"} else {"error_during_execution"},"is_error":!ok,
            "duration_ms":5,"num_turns":1,"stop_reason":"end_turn","session_id":self.session,"total_cost_usd":0.001,
            "usage":{"input_tokens":3,"output_tokens":4,"cache_read_input_tokens":0,"cache_creation_input_tokens":0},
            "modelUsage":{"fake-model":{}},"permission_denials":[],"terminal_reason":reason,"uuid":u,"user_message_uuid":uuid});
        if ok {
            r["result"] = json!(text);
        } else {
            r["errors"] = json!([text]);
        }
        out(r);
    }

    /// Ask permission and wait for the answer. Returns the response, or None on interrupt/EOF.
    fn ask(&mut self, tool: &str, tool_id: &str, input: Value) -> Option<Value> {
        let rid = format!("perm-{}", self.uuid());
        out(
            json!({"type":"control_request","request_id":rid,"request":{"subtype":"can_use_tool","tool_name":tool,"display_name":tool,
            "input":input,"permission_suggestions":[{"type":"setMode","mode":"acceptEdits","destination":"session"}],"tool_use_id":tool_id}}),
        );
        loop {
            let m = self.next(None)?;
            match m["type"].as_str() {
                Some("control_response") if m["response"]["request_id"] == json!(rid) => {
                    return Some(m["response"]["response"].clone());
                }
                Some("control_request") if self.control(&m) => {
                    out(json!({"type":"control_cancel_request","request_id":rid}));
                    return None;
                }
                _ => {}
            }
        }
    }

    fn tasks(&mut self, n: usize) {
        let tasks: Vec<Value> = (0..n).map(|i| json!({"task_id":format!("b{i}")})).collect();
        out(
            json!({"type":"system","subtype":"background_tasks_changed","tasks":tasks,"session_id":self.session}),
        );
    }

    /// The background task finished: claude begins a turn nobody sent.
    fn own_turn(&mut self) {
        self.due = None;
        self.tasks(0);
        self.init();
        self.text("msg_own", "saw it");
        let u = self.uuid();
        out(
            json!({"type":"result","subtype":"success","is_error":false,"session_id":self.session,"total_cost_usd":0.001,"usage":{},
            "terminal_reason":"completed","uuid":u,"result":"saw it","origin":{"kind":"task-notification"}}),
        );
    }

    fn turn(&mut self, text: &str, uuid: &str) {
        if let Some(mode) = self.then_mode.take() {
            self.mode = mode;
        }
        self.init();
        if let Some(mode) = text.strip_prefix("mode ") {
            self.mode = mode.to_owned();
            self.status();
        }
        let s = self.session.clone();
        if text.contains("approve") {
            let tool_id = format!("toolu_{}", self.n);
            let path = std::env::current_dir().unwrap().join("hello.txt");
            let input = json!({"file_path": path, "content": "hi"});
            out(
                json!({"type":"assistant","message":{"id":"msg_tool","role":"assistant","content":[{"type":"tool_use","id":tool_id,"name":"Write","input":input}]},"parent_tool_use_id":null,"session_id":s}),
            );
            let Some(resp) = self.ask("Write", &tool_id, input) else {
                self.result(uuid, false, "aborted_tools", "interrupted");
                return;
            };
            for update in resp["updatedPermissions"].as_array().into_iter().flatten() {
                if update["type"] == "setMode" {
                    self.mode = update["mode"].as_str().unwrap_or_default().to_owned();
                    self.status();
                }
            }
            if resp["behavior"] == "allow" {
                std::fs::write(&path, "hi").unwrap();
                out(
                    json!({"type":"user","message":{"role":"user","content":[{"tool_use_id":tool_id,"type":"tool_result","content":"File created successfully"}]},"parent_tool_use_id":null,"session_id":s,
                    "tool_use_result":{"type":"create","filePath":path,"content":"hi","structuredPatch":[]}}),
                );
                self.text("msg_done", "created hello.txt");
                self.result(uuid, true, "completed", "created hello.txt");
            } else {
                let msg = resp["message"].as_str().unwrap_or("denied").to_owned();
                out(
                    json!({"type":"user","message":{"role":"user","content":[{"type":"tool_result","content":msg,"is_error":true,"tool_use_id":tool_id}]},"parent_tool_use_id":null,"session_id":s}),
                );
                if resp["interrupt"] == json!(true) {
                    self.result(
                        uuid,
                        false,
                        "aborted_tools",
                        "[ede_diagnostic] result_type=user",
                    );
                } else {
                    self.text("msg_denied", "ok, not writing it");
                    self.result(uuid, true, "completed", "ok, not writing it");
                }
            }
        } else if text.contains("ask") {
            let tool_id = format!("toolu_{}", self.n);
            let input = json!({"questions":[{"question":"Which color?","header":"Color","multiSelect":false,
                "options":[{"label":"Red","description":"warm"},{"label":"Blue","description":"cool"}]}]});
            match self.ask("AskUserQuestion", &tool_id, input) {
                Some(resp) => {
                    let answer = resp["updatedInput"]["answers"]["Which color?"]
                        .as_str()
                        .unwrap_or("none")
                        .to_owned();
                    self.text("msg_q", &format!("you chose {answer}"));
                    self.result(uuid, true, "completed", "ok");
                }
                None => self.result(uuid, false, "aborted_tools", "interrupted"),
            }
        } else if text.contains("slow") {
            let msg = "msg_slow";
            out(
                json!({"type":"stream_event","event":{"type":"message_start","message":{"id":msg,"content":[]}},"session_id":s,"api_message_id":msg}),
            );
            out(
                json!({"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}},"session_id":s,"api_message_id":msg}),
            );
            for i in 0..400 {
                out(
                    json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":format!("{i} ")}},"session_id":s,"api_message_id":msg}),
                );
                match self.next(Some(Duration::from_millis(25))) {
                    None => return,
                    Some(m) if m["type"] == "control_request" && self.control(&m) => {
                        out(
                            json!({"type":"user","message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]},"session_id":s}),
                        );
                        self.result(
                            uuid,
                            false,
                            "aborted_streaming",
                            "[ede_diagnostic] result_type=user",
                        );
                        return;
                    }
                    _ => {}
                }
            }
            self.result(uuid, true, "completed", "done counting");
        } else if text.contains("background") {
            self.tasks(1);
            self.text("msg_bg", "started");
            self.result(uuid, true, "completed", "started");
            self.due = Some(Instant::now() + Duration::from_millis(400));
        } else {
            self.text(&format!("msg_{}", self.n), &format!("echo: {text}"));
            self.result(uuid, true, "completed", "echo");
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "--version") {
        println!("0.0.0-fake (Claude Code)");
        return;
    }
    let resume = args
        .iter()
        .position(|a| a == "--resume")
        .and_then(|i| args.get(i + 1))
        .cloned();
    if let Some(r) = &resume
        && std::env::var("FAKE_CLAUDE_LOSE_RESUME").as_deref() == Ok("1")
    {
        out(
            json!({"type":"result","subtype":"error_during_execution","duration_ms":0,"is_error":true,"num_turns":0,
            "session_id":r,"total_cost_usd":0,"usage":{},"modelUsage":{},"permission_denials":[],
            "errors":[format!("No conversation found with session ID: {r}")]}),
        );
        std::process::exit(1);
    }
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if let Ok(v) = serde_json::from_str::<Value>(&line)
                && tx.send(v).is_err()
            {
                break;
            }
        }
    });
    let log = std::env::var("FAKE_CLAUDE_LOG").ok().and_then(|p| {
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .ok()
    });
    let resume = resume.map(|r| match std::env::var_os("FAKE_CLAUDE_OTHER_ID") {
        Some(_) => format!("other-{r}"),
        None => r,
    });
    let session = resume.unwrap_or_else(|| format!("fake-{}", std::process::id()));
    let mut f = Fake {
        session,
        rx,
        n: 0,
        log,
        due: None,
        late: None,
        mode: args
            .iter()
            .position(|a| a == "--permission-mode")
            .and_then(|i| args.get(i + 1))
            .cloned()
            .unwrap_or_else(|| "default".into()),
        bypass: args
            .iter()
            .any(|a| a == "bypassPermissions" || a == "--allow-dangerously-skip-permissions"),
        then_mode: None,
    };
    f.note();
    if let Ok(argv) = std::env::var("FAKE_CLAUDE_ARGV_LOG") {
        let _ = std::fs::write(argv, args.join("\n"));
    }
    if let Ok(path) = std::env::var("FAKE_CLAUDE_ENV_LOG") {
        let mut vars: Vec<String> = std::env::vars().map(|(k, v)| format!("{k}={v}")).collect();
        vars.sort();
        let _ = std::fs::write(path, vars.join("\n"));
    }
    loop {
        let wait = f.due.map(|d| d.saturating_duration_since(Instant::now()));
        let Some(m) = f.next(wait) else { break };
        if m.is_null() {
            f.own_turn();
            continue;
        }
        match m["type"].as_str() {
            Some("control_request") => {
                f.control(&m);
            }
            Some("user") => {
                let text = m["message"]["content"]
                    .as_array()
                    .and_then(|c| c.iter().find(|b| b["type"] == "text"))
                    .and_then(|b| b["text"].as_str())
                    .unwrap_or_default()
                    .to_owned();
                let uuid = m["uuid"].as_str().unwrap_or_default().to_owned();
                if text == "/clear" {
                    f.clear(&uuid);
                } else {
                    f.turn(&text, &uuid);
                }
            }
            _ => {}
        }
    }
}
