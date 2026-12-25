//! Pure mapping from ACP messages to auriga's normalised events. No I/O: fed one parsed
//! JSON-RPC message at a time (notifications, the agent's requests, and the responses to our
//! `session/prompt`s), tested against recorded fixtures.

use crate::agents::Agent;
use auriga_core::DriverEvent;
use auriga_protocol::*;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashMap};

/// What a request from the agent needs to be answered later.
#[derive(Debug, Clone, PartialEq)]
pub enum Pending {
    /// `session/request_permission`: the JSON-RPC id and the offered options.
    Permission { id: Value, options: Vec<PermOption> },
    /// grok's `_x.ai/ask_user_question`.
    Question { id: Value, questions: Vec<String> },
}

impl Pending {
    pub fn id(&self) -> &Value {
        match self {
            Self::Permission { id, .. } | Self::Question { id, .. } => id,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PermOption {
    pub id: String,
    pub kind: String,
    pub name: String,
}

/// A request the mapper cannot answer as a user decision: the transport replies with an
/// error (`fs/*`, `terminal/*`, unknown extensions).
#[derive(Debug, Clone, PartialEq)]
pub struct Unhandled {
    pub id: Value,
    pub method: String,
}

#[derive(Debug, Default)]
pub struct Output {
    pub events: Vec<DriverEvent>,
    pub pending: Option<(String, Pending)>,
    pub unhandled: Option<Unhandled>,
}

/// A streaming message or thought.
struct OpenText {
    item_id: ItemId,
    reasoning: bool,
    text: String,
}

/// A tool call as the agent has described it so far.
#[derive(Debug, Clone, Default)]
struct Tool {
    kind: Option<String>,
    title: Option<String>,
    name: Option<String>,
    raw_input: Value,
    raw_output: Value,
    content: Vec<Value>,
    locations: Vec<String>,
    status: Option<String>,
    started: bool,
}

/// The prompt that is running.
struct OpenPrompt {
    rpc_id: u64,
    prompt_id: Option<String>,
    text: String,
    usage: Option<Usage>,
    model: Option<String>,
}

pub struct Mapper {
    agent: Agent,
    /// Prefix for item ids the agent does not name, unique per process.
    nonce: String,
    next: u64,
    text: Option<OpenText>,
    tools: HashMap<String, Tool>,
    plan: Option<(ItemId, Vec<PlanEntry>)>,
    prompt: Option<OpenPrompt>,
    /// The model the agent last said it switched to (grok `model_changed`).
    model: Option<String>,
}

impl Mapper {
    pub fn new(agent: Agent, nonce: impl Into<String>) -> Self {
        Self {
            agent,
            nonce: nonce.into(),
            next: 0,
            text: None,
            tools: HashMap::new(),
            plan: None,
            prompt: None,
            model: None,
        }
    }

    /// A `session/prompt` with JSON-RPC id `rpc_id` was sent.
    pub fn prompt_sent(&mut self, rpc_id: u64, prompt_id: Option<String>) {
        self.prompt = Some(OpenPrompt {
            rpc_id,
            prompt_id,
            text: String::new(),
            usage: None,
            model: None,
        });
    }

    pub fn prompt_open(&self) -> bool {
        self.prompt.is_some()
    }

    fn id(&mut self, kind: &str) -> ItemId {
        self.next += 1;
        ItemId(format!("{}:{kind}{}", self.nonce, self.next))
    }

    /// Map one message from the agent.
    pub fn on_message(&mut self, m: &Value) -> Output {
        let mut out = Output::default();
        let method = str_at(m, "method");
        let has_id = m.get("id").is_some_and(|i| !i.is_null());
        match (method, has_id) {
            (Some("session/update"), false) => {
                if let Some(u) = m.pointer("/params/update") {
                    self.on_update(u, &mut out.events);
                }
            }
            (Some(meth), false) if is_xai(meth, "session_notification") => {
                if let Some(u) = m.pointer("/params/update") {
                    self.on_xai_update(u, &mut out.events);
                }
            }
            (Some(meth), false) if is_xai(meth, "session/prompt_complete") => {
                let p = m.get("params").unwrap_or(&Value::Null);
                let pid = str_at(p, "promptId").unwrap_or_default();
                if self.matches_prompt(pid) {
                    let stop = str_at(p, "stopReason").unwrap_or("end_turn").to_owned();
                    let detail = p.get("agentResult").and_then(text_of);
                    self.end_turn(Ok((stop, Value::Null, detail)), &mut out.events);
                }
            }
            (Some("session/request_permission"), true) => {
                out.pending = self.on_permission(m, &mut out.events);
            }
            (Some(meth), true) if is_xai(meth, "ask_user_question") => {
                out.pending = self.on_question(m, &mut out.events);
            }
            (Some(meth), true) => {
                out.unhandled = Some(Unhandled {
                    id: m["id"].clone(),
                    method: meth.to_owned(),
                });
            }
            (None, true) => {
                let id = m.get("id").and_then(Value::as_u64);
                if id.is_some() && id == self.prompt.as_ref().map(|p| p.rpc_id) {
                    let res = match m.get("error") {
                        Some(e) => Err(crate::rpc::RpcError::from_value(e)),
                        None => {
                            let r = m.get("result").cloned().unwrap_or(Value::Null);
                            let stop = str_at(&r, "stopReason").unwrap_or("end_turn").to_owned();
                            Ok((stop, r.get("_meta").cloned().unwrap_or(Value::Null), None))
                        }
                    };
                    self.end_turn(res, &mut out.events);
                }
            }
            _ => {}
        }
        out
    }

    /// Whether an agent-side prompt id belongs to the running prompt. Background wakes
    /// (grok `task-completed-…`) never do.
    fn matches_prompt(&self, pid: &str) -> bool {
        let Some(p) = &self.prompt else { return false };
        if pid.starts_with("task-completed-") {
            return false;
        }
        match &p.prompt_id {
            Some(ours) if !pid.is_empty() => ours == pid || !self.agent.prompt_id_meta,
            _ => true,
        }
    }

    fn on_update(&mut self, u: &Value, out: &mut Vec<DriverEvent>) {
        match str_at(u, "sessionUpdate") {
            Some("agent_message_chunk") => self.on_text(false, u, out),
            Some("agent_thought_chunk") => self.on_text(true, u, out),
            Some("tool_call") => {
                self.close_text(out);
                self.on_tool(u, true, out);
            }
            Some("tool_call_update") => {
                self.close_text(out);
                self.on_tool(u, false, out);
            }
            Some("plan") => {
                self.close_text(out);
                self.on_plan(u, out);
            }
            // user_message_chunk (echo/replay), available_commands_update,
            // current_mode_update, config_option_update, session_info_update, usage_update.
            _ => {}
        }
    }

    fn on_xai_update(&mut self, u: &Value, _out: &mut [DriverEvent]) {
        if str_at(u, "sessionUpdate") == Some("model_changed")
            && let Some(m) = str_at(u, "model_id")
        {
            self.model = Some(m.to_owned());
        }
        if str_at(u, "sessionUpdate") == Some("turn_completed")
            && self.matches_prompt(str_at(u, "prompt_id").unwrap_or_default())
            && let Some(p) = self.prompt.as_mut()
            && let Some(usage) = u.get("usage")
        {
            p.usage = Some(usage_from(usage));
        }
    }

    fn on_text(&mut self, reasoning: bool, u: &Value, out: &mut Vec<DriverEvent>) {
        let Some(t) = u.get("content").and_then(text_of) else {
            return;
        };
        if t.is_empty() {
            return;
        }
        if self.text.as_ref().is_some_and(|o| o.reasoning != reasoning) {
            self.close_text(out);
        }
        if self.text.is_none() {
            let item_id = self.id(if reasoning { "r" } else { "m" });
            let body = if reasoning {
                ItemBody::Reasoning {
                    text: String::new(),
                }
            } else {
                ItemBody::Message {
                    text: String::new(),
                }
            };
            out.push(DriverEvent::ItemStarted(Item::new(
                item_id.clone(),
                ItemStatus::InProgress,
                body,
            )));
            self.text = Some(OpenText {
                item_id,
                reasoning,
                text: String::new(),
            });
        }
        let open = self.text.as_mut().expect("opened above");
        open.text.push_str(&t);
        if !reasoning && let Some(p) = self.prompt.as_mut() {
            p.text.push_str(&t);
        }
        out.push(DriverEvent::ItemDelta {
            item_id: open.item_id.clone(),
            field: DeltaField::Text,
            delta: t,
        });
    }

    fn close_text(&mut self, out: &mut Vec<DriverEvent>) {
        if let Some(o) = self.text.take() {
            let body = if o.reasoning {
                ItemBody::Reasoning { text: o.text }
            } else {
                ItemBody::Message { text: o.text }
            };
            out.push(DriverEvent::ItemCompleted(Item::new(
                o.item_id,
                ItemStatus::Completed,
                body,
            )));
        }
    }

    fn on_tool(&mut self, u: &Value, is_new: bool, out: &mut Vec<DriverEvent>) {
        let Some(id) = str_at(u, "toolCallId") else {
            return;
        };
        let t = self.tools.entry(id.to_owned()).or_default();
        merge_tool(t, u);
        let status = match t.status.as_deref() {
            Some("completed") => ItemStatus::Completed,
            Some("failed") => ItemStatus::Failed,
            _ => ItemStatus::InProgress,
        };
        let item = Item::new(id, status, tool_body(t));
        let done = status != ItemStatus::InProgress;
        if !t.started {
            t.started = true;
            let mut started = item.clone();
            started.status = ItemStatus::InProgress;
            out.push(DriverEvent::ItemStarted(started));
            if !done {
                return;
            }
        }
        if done {
            self.tools.remove(id);
            out.push(DriverEvent::ItemCompleted(item));
        } else if !is_new {
            out.push(DriverEvent::ItemUpdated(item));
        }
    }

    fn on_plan(&mut self, u: &Value, out: &mut Vec<DriverEvent>) {
        let entries: Vec<PlanEntry> = u
            .get("entries")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .map(|e| PlanEntry {
                        text: str_at(e, "content").unwrap_or_default().to_owned(),
                        status: match str_at(e, "status") {
                            Some("in_progress") => PlanStatus::InProgress,
                            Some("completed") => PlanStatus::Completed,
                            _ => PlanStatus::Pending,
                        },
                    })
                    .collect()
            })
            .unwrap_or_default();
        let body = ItemBody::Plan {
            entries: entries.clone(),
        };
        match &mut self.plan {
            Some((id, last)) => {
                *last = entries;
                out.push(DriverEvent::ItemUpdated(Item::new(
                    id.clone(),
                    ItemStatus::InProgress,
                    body,
                )));
            }
            None => {
                let id = self.id("p");
                self.plan = Some((id.clone(), entries));
                out.push(DriverEvent::ItemStarted(Item::new(
                    id,
                    ItemStatus::InProgress,
                    body,
                )));
            }
        }
    }

    fn on_permission(
        &mut self,
        m: &Value,
        out: &mut Vec<DriverEvent>,
    ) -> Option<(String, Pending)> {
        self.close_text(out);
        let params = m.get("params").unwrap_or(&Value::Null);
        let tc = params.get("toolCall").unwrap_or(&Value::Null);
        let tool_id = str_at(tc, "toolCallId").map(str::to_owned);
        // The permission's tool call may carry more than the updates did.
        let mut tool = tool_id
            .as_ref()
            .and_then(|i| self.tools.get(i).cloned())
            .unwrap_or_default();
        merge_tool(&mut tool, tc);
        if let Some(i) = &tool_id
            && !self.tools.get(i).is_some_and(|t| t.started)
        {
            let mut u = tc.clone();
            if let Some(o) = u.as_object_mut() {
                o.insert("toolCallId".into(), json!(i));
            }
            self.on_tool(&u, true, out);
        }
        let options: Vec<PermOption> = params
            .get("options")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .map(|o| PermOption {
                        id: str_at(o, "optionId").unwrap_or_default().to_owned(),
                        kind: str_at(o, "kind").unwrap_or_default().to_owned(),
                        name: str_at(o, "name").unwrap_or_default().to_owned(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        let ask = Ask::Approval(approval(&tool, tool_id.map(ItemId)));
        let key = key_of(&m["id"]);
        out.push(DriverEvent::Request {
            key: key.clone(),
            ask,
        });
        Some((
            key,
            Pending::Permission {
                id: m["id"].clone(),
                options,
            },
        ))
    }

    fn on_question(&mut self, m: &Value, out: &mut Vec<DriverEvent>) -> Option<(String, Pending)> {
        self.close_text(out);
        let p = m.get("params").unwrap_or(&Value::Null);
        let p = p.get("params").unwrap_or(p); // the wrapped form nests params once more
        let questions: Vec<QuestionPrompt> = p
            .get("questions")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .map(|q| QuestionPrompt {
                        question: str_at(q, "question").unwrap_or_default().to_owned(),
                        header: None,
                        options: q
                            .get("options")
                            .and_then(Value::as_array)
                            .map(|o| {
                                o.iter()
                                    .map(|o| QuestionOption {
                                        label: str_at(o, "label").unwrap_or_default().to_owned(),
                                        description: str_at(o, "description").map(str::to_owned),
                                    })
                                    .collect()
                            })
                            .unwrap_or_default(),
                        multi_select: q
                            .get("multiSelect")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        free_text: true,
                    })
                    .collect()
            })
            .unwrap_or_default();
        let key = key_of(&m["id"]);
        let texts = questions.iter().map(|q| q.question.clone()).collect();
        out.push(DriverEvent::Request {
            key: key.clone(),
            ask: Ask::Question(Question {
                questions,
                item_id: str_at(p, "toolCallId").map(ItemId::from),
            }),
        });
        Some((
            key,
            Pending::Question {
                id: m["id"].clone(),
                questions: texts,
            },
        ))
    }

    /// The running prompt ended: close open items and report the turn's end.
    fn end_turn(
        &mut self,
        res: Result<(String, Value, Option<String>), crate::rpc::RpcError>,
        out: &mut Vec<DriverEvent>,
    ) {
        let Some(mut p) = self.prompt.take() else {
            return;
        };
        self.close_text(out);
        let cancelled = matches!(&res, Ok((s, _, _)) if s == "cancelled");
        let open: Vec<(String, Tool)> = self.tools.drain().collect();
        for (id, t) in open {
            if t.started {
                let status = if cancelled {
                    ItemStatus::Cancelled
                } else {
                    ItemStatus::Completed
                };
                out.push(DriverEvent::ItemCompleted(Item::new(
                    id,
                    status,
                    tool_body(&t),
                )));
            }
        }
        if let Some((id, entries)) = self.plan.take() {
            out.push(DriverEvent::ItemCompleted(Item::new(
                id,
                ItemStatus::Completed,
                ItemBody::Plan { entries },
            )));
        }
        let (status, failure) = match res {
            Ok((stop, meta, detail)) => {
                if let Some(u) = meta.get("usage") {
                    p.usage = Some(usage_from(u));
                }
                if let Some(m) = str_at(&meta, "modelId") {
                    p.model = Some(m.to_owned());
                }
                classify_stop(&self.agent, &stop, detail.as_deref(), &p.text)
            }
            Err(e) => (
                TurnStatus::Failed,
                Some(classify_text(&e.text(), Some(e.code))),
            ),
        };
        let usage = p.usage.take().map(|mut u| {
            u.model = u.model.or(p.model.take()).or_else(|| self.model.clone());
            u
        });
        if let Some(u) = &usage {
            let id = self.id("u");
            out.push(DriverEvent::ItemCompleted(Item::new(
                id,
                ItemStatus::Completed,
                ItemBody::Usage(u.clone()),
            )));
        }
        out.push(DriverEvent::TurnEnded {
            status,
            failure,
            usage,
        });
    }
}

fn is_xai(method: &str, name: &str) -> bool {
    method
        .strip_prefix("_x.ai/")
        .or_else(|| method.strip_prefix("x.ai/"))
        == Some(name)
}

pub fn key_of(id: &Value) -> String {
    match id {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn str_at<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

/// Text of an ACP content block (or a bare string).
fn text_of(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Object(o) => match o.get("type").and_then(Value::as_str) {
            Some("text") | None => o.get("text").and_then(Value::as_str).map(str::to_owned),
            Some("content") => o.get("content").and_then(text_of),
            Some("resource_link") => o.get("uri").and_then(Value::as_str).map(str::to_owned),
            _ => None,
        },
        _ => None,
    }
}

fn merge_tool(t: &mut Tool, u: &Value) {
    if let Some(k) = str_at(u, "kind") {
        t.kind = Some(k.to_owned());
    }
    if let Some(s) = str_at(u, "title") {
        t.title = Some(s.to_owned());
    }
    if let Some(s) = str_at(u, "status") {
        t.status = Some(s.to_owned());
    }
    let xtool = u.pointer("/_meta/x.ai~1tool");
    if let Some(n) = xtool.and_then(|x| str_at(x, "name")) {
        t.name = Some(n.to_owned());
    }
    if t.kind.is_none() {
        // grok's first tool_call has no kind; its x.ai metadata does.
        t.kind = xtool.and_then(|x| str_at(x, "kind")).map(|k| match k {
            "write" => "edit".to_owned(),
            other => other.to_owned(),
        });
    }
    if let Some(i) = u.get("rawInput").filter(|v| !v.is_null()) {
        t.raw_input = i.clone();
    }
    if let Some(o) = u.get("rawOutput").filter(|v| !v.is_null()) {
        t.raw_output = o.clone();
    }
    if let Some(c) = u.get("content").and_then(Value::as_array) {
        t.content = c.clone();
    }
    if let Some(l) = u.get("locations").and_then(Value::as_array)
        && !l.is_empty()
    {
        t.locations = l
            .iter()
            .filter_map(|l| str_at(l, "path").map(str::to_owned))
            .collect();
    }
}

/// The ACP tool kind, inferred from the input when the agent did not say.
fn kind_of(t: &Tool) -> &str {
    if let Some(k) = t.kind.as_deref().filter(|k| *k != "other") {
        return k;
    }
    let i = &t.raw_input;
    if i.get("command").is_some() {
        "execute"
    } else if i.get("url").is_some() {
        "fetch"
    } else if (i.get("file_path").is_some() || i.get("path").is_some())
        && (i.get("content").is_some() || i.get("new_string").is_some())
    {
        "edit"
    } else {
        t.kind.as_deref().unwrap_or("other")
    }
}

fn command_of(t: &Tool) -> String {
    match t.raw_input.get("command") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" "),
        _ => t
            .title
            .clone()
            .map(|s| {
                s.trim_start_matches("Execute ")
                    .trim_matches('`')
                    .to_owned()
            })
            .unwrap_or_default(),
    }
}

/// Plain text from content blocks (not diffs).
fn content_text(t: &Tool) -> String {
    t.content
        .iter()
        .filter_map(text_of)
        .collect::<Vec<_>>()
        .join("\n")
}

fn output_of(t: &Tool) -> Option<String> {
    let o = &t.raw_output;
    let from_raw = match o {
        Value::String(s) => Some(s.clone()),
        Value::Object(m) => ["output_for_prompt", "output", "stdout", "result", "content"]
            .iter()
            .find_map(|k| m.get(*k).and_then(Value::as_str).map(str::to_owned))
            .or_else(|| {
                m.values().find_map(|v| {
                    v.get("tool_output_for_prompt")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
            }),
        _ => None,
    };
    from_raw.or_else(|| {
        let c = content_text(t);
        let desc = str_at(&t.raw_input, "description").unwrap_or_default();
        (!c.is_empty() && c != desc).then_some(c)
    })
}

fn exit_code(t: &Tool) -> Option<i32> {
    if t.status.as_deref() != Some("completed") && t.status.as_deref() != Some("failed") {
        return None; // grok re-reports exit_code 0 while still running
    }
    ["exit_code", "exitCode"]
        .iter()
        .find_map(|k| t.raw_output.get(*k).and_then(Value::as_i64))
        .map(|c| c as i32)
}

fn diff(old: &str, new: &str) -> String {
    let mut d = String::new();
    for l in old.lines() {
        d.push('-');
        d.push_str(l);
        d.push('\n');
    }
    for l in new.lines() {
        d.push('+');
        d.push_str(l);
        d.push('\n');
    }
    d
}

fn file_changes(t: &Tool) -> Vec<FileChange> {
    let deleting = t.kind.as_deref() == Some("delete");
    let mut changes: Vec<FileChange> = t
        .content
        .iter()
        .filter(|c| str_at(c, "type") == Some("diff"))
        .map(|c| {
            let old = c.get("oldText").and_then(Value::as_str);
            let new = str_at(c, "newText").unwrap_or_default();
            FileChange {
                path: str_at(c, "path").unwrap_or_default().to_owned(),
                kind: match old {
                    _ if deleting => FileChangeKind::Delete,
                    None | Some("") => FileChangeKind::Add,
                    Some(_) => FileChangeKind::Update,
                },
                diff: Some(diff(old.unwrap_or_default(), new)),
            }
        })
        .collect();
    if changes.is_empty() {
        let paths = if t.locations.is_empty() {
            path_of(&t.raw_input).into_iter().collect()
        } else {
            t.locations.clone()
        };
        changes = paths
            .into_iter()
            .map(|path| FileChange {
                path,
                kind: if deleting {
                    FileChangeKind::Delete
                } else {
                    FileChangeKind::Update
                },
                diff: None,
            })
            .collect();
    }
    changes
}

fn path_of(input: &Value) -> Option<String> {
    ["file_path", "path", "filePath", "abs_path"]
        .iter()
        .find_map(|k| str_at(input, k).map(str::to_owned))
}

fn tool_name(t: &Tool) -> String {
    t.name
        .clone()
        .or_else(|| t.title.clone())
        .or_else(|| t.kind.clone())
        .unwrap_or_else(|| "tool".into())
}

fn tool_body(t: &Tool) -> ItemBody {
    match kind_of(t) {
        "execute" => ItemBody::Command {
            command: command_of(t),
            cwd: str_at(&t.raw_input, "cwd")
                .or_else(|| str_at(&t.raw_output, "current_dir"))
                .map(str::to_owned),
            description: str_at(&t.raw_input, "description").map(str::to_owned),
            output: output_of(t).unwrap_or_default(),
            exit_code: exit_code(t),
        },
        "edit" | "delete" | "move" => ItemBody::FileChange {
            changes: file_changes(t),
        },
        "fetch" => ItemBody::Web {
            action: if t.raw_input.get("url").is_some() {
                WebAction::Fetch
            } else {
                WebAction::Search
            },
            query: str_at(&t.raw_input, "query").map(str::to_owned),
            url: str_at(&t.raw_input, "url").map(str::to_owned),
            output: output_of(t),
        },
        _ => {
            let name = tool_name(t);
            if name.contains("web_search") || name.contains("search_web") {
                return ItemBody::Web {
                    action: WebAction::Search,
                    query: str_at(&t.raw_input, "query").map(str::to_owned),
                    url: None,
                    output: output_of(t),
                };
            }
            let (server, name) = match name.split_once("__") {
                Some((s, n)) if !s.is_empty() && !n.is_empty() => {
                    (Some(s.to_owned()), n.to_owned())
                }
                _ => (None, name),
            };
            ItemBody::Tool {
                name,
                server,
                input: t.raw_input.clone(),
                output: output_of(t),
            }
        }
    }
}

/// The approval for a permission request. `input` carries the agent's raw input plus the
/// normalised `command` / `file_path` keys auriga's policy reads.
fn approval(t: &Tool, item_id: Option<ItemId>) -> Approval {
    let kind = kind_of(t);
    let approval_kind = match kind {
        "execute" => ApprovalKind::Command,
        "edit" | "delete" | "move" => ApprovalKind::File,
        "fetch" => ApprovalKind::Network,
        _ => ApprovalKind::Tool,
    };
    let mut input = match &t.raw_input {
        Value::Object(m) => m.clone(),
        Value::Null => Map::new(),
        other => {
            let mut m = Map::new();
            m.insert("input".into(), other.clone());
            m
        }
    };
    let path = path_of(&t.raw_input).or_else(|| t.locations.first().cloned());
    match approval_kind {
        ApprovalKind::Command => {
            input.insert("command".into(), json!(command_of(t)));
        }
        ApprovalKind::File => {
            if let Some(p) = &path {
                input.insert("file_path".into(), json!(p));
            }
        }
        _ => {}
    }
    let title = t.title.clone().unwrap_or_else(|| match approval_kind {
        ApprovalKind::Command => format!("Run {}", command_of(t)),
        _ => tool_name(t),
    });
    Approval {
        approval_kind,
        title: title.replace('`', ""),
        detail: str_at(&t.raw_input, "description").map(str::to_owned),
        tool_name: tool_name(t),
        input: Value::Object(input),
        item_id,
        blocked_path: None,
        reason: None,
        session_updates: Vec::new(),
    }
}

/// The `session/request_permission` result (or the ask_user_question result) for a decision.
/// `session_allow_ids`: see [`Agent::session_allow_ids`].
pub fn response(pending: &Pending, d: &Decision, session_allow_ids: Option<&[&str]>) -> Value {
    match pending {
        Pending::Permission { options, .. } => {
            let find = |kinds: &[&str]| {
                kinds
                    .iter()
                    .find_map(|k| options.iter().find(|o| o.kind == *k))
                    .map(|o| o.id.clone())
            };
            let chosen = match d {
                Decision::Allow | Decision::Answer { .. } => find(&["allow_once", "allow_always"]),
                Decision::AllowForSession { .. } => options
                    .iter()
                    .find(|o| {
                        o.kind == "allow_always"
                            && session_allow_ids.is_none_or(|ids| ids.contains(&o.id.as_str()))
                    })
                    .map(|o| o.id.clone())
                    .or_else(|| find(&["allow_once"])),
                Decision::Deny { .. } => find(&["reject_once", "reject_always"]),
                // The spec's way to stop: answer cancelled, then session/cancel.
                Decision::DenyAndStop { .. } => None,
            };
            match chosen {
                Some(id) => json!({ "outcome": { "outcome": "selected", "optionId": id } }),
                None => json!({ "outcome": { "outcome": "cancelled" } }),
            }
        }
        Pending::Question { questions, .. } => match d {
            Decision::Answer { answers } => {
                let map: BTreeMap<String, Vec<String>> = questions
                    .iter()
                    .filter_map(|q| {
                        answers.get(q).map(|a| {
                            (
                                q.clone(),
                                a.split(", ").map(str::to_owned).collect::<Vec<_>>(),
                            )
                        })
                    })
                    .collect();
                json!({ "outcome": "accepted", "answers": map })
            }
            _ => json!({ "outcome": "cancelled" }),
        },
    }
}

/// Turn end from an ACP stop reason.
pub fn classify_stop(
    agent: &Agent,
    stop: &str,
    detail: Option<&str>,
    reply: &str,
) -> (TurnStatus, Option<Failure>) {
    match stop {
        "cancelled" => (TurnStatus::Interrupted, None),
        "refusal" if agent.id == "agy" => (
            // agy maps only the SDK's QUOTA_EXHAUSTED to refusal.
            TurnStatus::Failed,
            Some(Failure::new(
                FailureClass::UsageLimit,
                detail.unwrap_or("Antigravity quota exhausted"),
            )),
        ),
        "refusal" => (
            TurnStatus::Failed,
            Some(Failure::new(
                FailureClass::ProviderError,
                detail.unwrap_or("the model refused"),
            )),
        ),
        "rate_limit" => (
            TurnStatus::Failed,
            Some(Failure::new(
                FailureClass::UsageLimit,
                detail.unwrap_or("usage limit reached"),
            )),
        ),
        "error" => (
            TurnStatus::Failed,
            Some(classify_text(detail.unwrap_or("the agent failed"), None)),
        ),
        _ => {
            let r = reply.trim();
            if !r.is_empty() && agent.auth_replies.contains(&r) {
                return (
                    TurnStatus::Failed,
                    Some(Failure::new(
                        FailureClass::Auth,
                        format!(
                            "{} reported \"{r}\": sign in again in the {} CLI and verify the account",
                            agent.id, agent.bin
                        ),
                    )),
                );
            }
            (TurnStatus::Completed, None)
        }
    }
}

/// Classify an agent error message (and JSON-RPC code).
pub fn classify_text(text: &str, code: Option<i64>) -> Failure {
    let l = text.to_lowercase();
    let first = text.lines().next().unwrap_or(text).trim().to_owned();
    let class = if l.contains("quota")
        || l.contains("resource_exhausted")
        || l.contains("rate limit")
        || l.contains("rate_limit")
        || l.contains("usage limit")
        || l.contains(" 429")
    {
        FailureClass::UsageLimit
    } else if code == Some(-32000)
        || l.contains("not logged in")
        || l.contains("not authenticated")
        || l.contains("unauthenticated")
        || l.contains("unauthorized")
        || l.contains("sign in")
        || l.contains("log in")
        || l.contains("login")
        || l.contains("verify your account")
        || l.contains("not eligible")
        || l.contains("auth")
    {
        FailureClass::Auth
    } else {
        FailureClass::ProviderError
    };
    Failure::new(class, first)
}

/// Whether a failed `session/load` means the session is gone (vs. auth or a crash).
pub fn load_failure(e: &crate::rpc::RpcError) -> Failure {
    let f = classify_text(&e.text(), Some(e.code));
    match f.class {
        FailureClass::Auth | FailureClass::UsageLimit => f,
        _ => Failure::new(FailureClass::ResumeLost, e.text()),
    }
}

fn usage_from(u: &Value) -> Usage {
    let n = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| u.get(*k).and_then(Value::as_u64))
            .unwrap_or(0)
    };
    Usage {
        model: None,
        input_tokens: n(&["inputTokens", "input_tokens"]),
        output_tokens: n(&["outputTokens", "output_tokens"]),
        cache_read_tokens: n(&["cachedReadTokens", "cache_read_input_tokens"]),
        cache_write_tokens: n(&["cacheCreationTokens", "cache_creation_input_tokens"]),
        // xAI reports cost in ticks of 1e-10 USD.
        cost_usd: u
            .get("costUsdTicks")
            .and_then(Value::as_u64)
            .map(|t| t as f64 / 1e10),
        duration_ms: u.get("apiDurationMs").and_then(Value::as_u64),
    }
}

/// History an agent replays on `session/load` before answering: (updates, conversation
/// updates). auriga already has the history in its log and drops the replay.
pub fn count_replay(messages: &[Value]) -> (usize, usize) {
    let mut all = 0;
    let mut convo = 0;
    for m in messages {
        if str_at(m, "method") == Some("session/update") {
            all += 1;
            if matches!(
                m.pointer("/params/update/sessionUpdate")
                    .and_then(Value::as_str),
                Some("user_message_chunk" | "agent_message_chunk" | "tool_call")
            ) {
                convo += 1;
            }
        }
    }
    (all, convo)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::{AGY, GROK};

    fn perm(options: &[(&str, &str)]) -> Pending {
        Pending::Permission {
            id: json!(0),
            options: options
                .iter()
                .map(|(id, kind)| PermOption {
                    id: (*id).into(),
                    kind: (*kind).into(),
                    name: String::new(),
                })
                .collect(),
        }
    }

    fn chosen(v: &Value) -> Option<&str> {
        v.pointer("/outcome/optionId").and_then(Value::as_str)
    }

    #[test]
    fn decisions_pick_options() {
        let bash = perm(&[
            ("always-allow", "allow_always"),
            ("allow-once", "allow_once"),
            ("reject-once", "reject_once"),
            ("reject-always", "reject_always"),
        ]);
        let ids = GROK.session_allow_ids;
        assert_eq!(
            chosen(&response(&bash, &Decision::Allow, ids)),
            Some("allow-once")
        );
        // grok's bash allow-always persists a project grant: allow once instead.
        let session = Decision::AllowForSession { rule: None };
        assert_eq!(chosen(&response(&bash, &session, ids)), Some("allow-once"));
        let edits = perm(&[
            ("allow-edits-session", "allow_always"),
            ("allow-once", "allow_once"),
        ]);
        assert_eq!(
            chosen(&response(&edits, &session, ids)),
            Some("allow-edits-session")
        );
        assert_eq!(
            chosen(&response(&bash, &session, AGY.session_allow_ids)),
            Some("always-allow")
        );
        let deny = Decision::Deny { message: None };
        assert_eq!(chosen(&response(&bash, &deny, ids)), Some("reject-once"));
        let stop = response(&bash, &Decision::DenyAndStop { message: None }, ids);
        assert_eq!(stop, json!({ "outcome": { "outcome": "cancelled" } }));
    }

    #[test]
    fn question_answers_split_labels() {
        let q = Pending::Question {
            id: json!(3),
            questions: vec!["Which?".into()],
        };
        let d = Decision::Answer {
            answers: [("Which?".to_string(), "A, B".to_string())].into(),
        };
        assert_eq!(
            response(&q, &d, None),
            json!({ "outcome": "accepted", "answers": { "Which?": ["A", "B"] } })
        );
        assert_eq!(
            response(&q, &Decision::Deny { message: None }, None),
            json!({ "outcome": "cancelled" })
        );
    }

    #[test]
    fn classifies_errors() {
        assert_eq!(
            classify_text("RESOURCE_EXHAUSTED: quota", None).class,
            FailureClass::UsageLimit
        );
        assert_eq!(
            classify_text("Authentication required", Some(-32000)).class,
            FailureClass::Auth
        );
        assert_eq!(
            classify_text(
                "Eligibility check failed: Your current account is not eligible\nhttps://x",
                None
            ),
            Failure::new(
                FailureClass::Auth,
                "Eligibility check failed: Your current account is not eligible"
            )
        );
        assert_eq!(
            classify_text("boom", Some(-32603)).class,
            FailureClass::ProviderError
        );
        let lost = load_failure(&crate::rpc::RpcError {
            code: -32603,
            message: "Path not found.".into(),
            data: None,
        });
        assert_eq!(lost.class, FailureClass::ResumeLost);
    }

    #[test]
    fn stop_reasons() {
        assert_eq!(
            classify_stop(&GROK, "cancelled", None, "").0,
            TurnStatus::Interrupted
        );
        assert_eq!(
            classify_stop(&AGY, "refusal", None, "").1.unwrap().class,
            FailureClass::UsageLimit
        );
        assert_eq!(
            classify_stop(&GROK, "rate_limit", None, "")
                .1
                .unwrap()
                .class,
            FailureClass::UsageLimit
        );
        assert_eq!(
            classify_stop(&AGY, "end_turn", None, "\n⚠ Verification Required\n")
                .1
                .unwrap()
                .class,
            FailureClass::Auth
        );
        assert_eq!(
            classify_stop(&GROK, "end_turn", None, "⚠ Verification Required").0,
            TurnStatus::Completed
        );
    }
}
