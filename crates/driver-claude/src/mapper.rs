//! Pure mapping from claude's stream-json messages to auriga's normalised events.
//! No I/O: fed one parsed line at a time, tested against recorded fixtures.

use auriga_core::DriverEvent;
use auriga_core::clock;
use auriga_protocol::*;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};

/// A streaming text or thinking block.
struct OpenBlock {
    item_id: ItemId,
    reasoning: bool,
    text: String,
    parent: Option<ItemId>,
}

/// A tool use waiting for its result.
struct OpenTool {
    item: Item,
}

/// What a `can_use_tool` request needs to be answered later.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingPermission {
    pub tool_name: String,
    pub input: Value,
    pub suggestions: Vec<Value>,
    pub tool_use_id: Option<String>,
}

/// A `/clear` that was sent and not answered yet.
struct Clear {
    uuid: String,
    /// The conversation claude opened for it.
    opened: Option<String>,
    /// The mode claude last reported for the new conversation.
    mode: Option<ClaudePermissionMode>,
    /// Claude announced a pass in the old conversation. Its answer to the clear when nothing
    /// follows, else a turn it began by itself.
    announced: bool,
}

#[derive(Default)]
pub struct Mapper {
    /// (api message id, block index) → open streaming block.
    blocks: HashMap<(String, u64), OpenBlock>,
    /// The API message currently streaming (when stream events lack `api_message_id`).
    current_message: Option<String>,
    /// API message ids whose text/thinking arrived through stream events.
    streamed: HashSet<String>,
    tools: HashMap<String, OpenTool>,
    /// User message uuids sent and not yet answered by a `result`.
    awaiting: Vec<String>,
    /// A turn is open: auriga started one, or claude began one by itself.
    turn_open: bool,
    last_rejection: Option<RateLimit>,
    session_id: Option<String>,
    clear: Option<Clear>,
    /// claude's `total_cost_usd` is cumulative per process; turns report the difference.
    cost_so_far: f64,
}

impl Mapper {
    pub fn new() -> Self {
        Self::default()
    }

    /// A mapper for a process that resumes this session.
    pub fn resuming(session_id: Option<String>) -> Self {
        Self {
            session_id,
            ..Self::default()
        }
    }

    /// The native session id: the resumed one, or once `system/init` was seen.
    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    /// A user message with this uuid was written to the CLI.
    pub fn sent_user(&mut self, uuid: String, steer: bool) {
        self.awaiting.push(uuid);
        // A steer can reach claude just after its turn ended. Claude then runs it as a turn
        // of its own, which `init` announces.
        self.turn_open |= !steer;
    }

    /// `/clear` was written to the CLI. Its answer is no turn: claude opens a new conversation,
    /// names it in `init`, and sends an empty `result`.
    pub fn sent_clear(&mut self, uuid: String) {
        self.clear = Some(Clear {
            uuid,
            opened: None,
            mode: None,
            announced: false,
        });
    }

    /// Map one stdout message (not a control_response). Returns the events and, for a
    /// `can_use_tool` request, what is needed to answer it.
    pub fn on_message(
        &mut self,
        m: &Value,
    ) -> (Vec<DriverEvent>, Option<(String, PendingPermission)>) {
        let mut out = Vec::new();
        let mut perm = None;
        let own_turn = matches!(
            str_at(m, "type"),
            Some("stream_event" | "assistant" | "user" | "control_request")
        ) || is_own_turn(m);
        if own_turn
            && let Some(clear) = &mut self.clear
            && std::mem::take(&mut clear.announced)
        {
            out.push(DriverEvent::TurnBegan);
        }
        match str_at(m, "type") {
            Some("system") => self.on_system(m, &mut out),
            Some("stream_event") => self.on_stream(m, &mut out),
            Some("assistant") => self.on_assistant(m, &mut out),
            Some("user") => self.on_user(m, &mut out),
            Some("rate_limit_event") => self.on_rate_limit(m, &mut out),
            Some("result") => self.on_result(m, &mut out),
            Some("control_request") => perm = self.on_control_request(m, &mut out),
            Some("control_cancel_request") => {
                if let Some(id) = str_at(m, "request_id") {
                    out.push(DriverEvent::RequestCancelled { key: id.to_owned() });
                }
            }
            _ => {}
        }
        (out, perm)
    }

    fn on_system(&mut self, m: &Value, out: &mut Vec<DriverEvent>) {
        match str_at(m, "subtype") {
            Some("init") => {
                // Another id is the answer to a clear. The same one opens a turn claude began by
                // itself just before it read the clear.
                if let Some(clear) = &mut self.clear
                    && let Some(sid) = str_at(m, "session_id")
                    && self.session_id.as_deref() != Some(sid)
                {
                    clear.opened = Some(sid.to_owned());
                    clear.mode = mode_in(m);
                    return;
                }
                if let Some(sid) = str_at(m, "session_id") {
                    self.session_id = Some(sid.to_owned());
                    out.push(DriverEvent::Native {
                        native_id: sid.to_owned(),
                        model: str_at(m, "model").map(str::to_owned),
                    });
                }
                out.extend(mode_in(m).map(DriverEvent::PermissionMode));
                // `init` opens every turn, including the ones claude begins by itself when a
                // background task finishes.
                if !self.turn_open {
                    self.turn_open = true;
                    match &mut self.clear {
                        Some(clear) => clear.announced = true,
                        None => out.push(DriverEvent::TurnBegan),
                    }
                }
            }
            Some("status") => match (&mut self.clear, mode_in(m)) {
                // About the new conversation, which has no session yet. The last word counts.
                (Some(clear), Some(mode)) if clear.opened.is_some() => clear.mode = Some(mode),
                (_, mode) => out.extend(mode.map(DriverEvent::PermissionMode)),
            },
            Some("background_tasks_changed") => {
                if let Some(tasks) = m.get("tasks").and_then(Value::as_array) {
                    out.push(DriverEvent::BackgroundTasks(tasks.len() as u32));
                }
            }
            Some("api_retry") => out.push(DriverEvent::Notice {
                level: NoticeLevel::Warning,
                code: "api_retry".into(),
                message: format!(
                    "The provider API is retrying (attempt {}).",
                    m.get("attempt").and_then(Value::as_u64).unwrap_or(0)
                ),
            }),
            Some("compact_boundary") => out.push(DriverEvent::Notice {
                level: NoticeLevel::Info,
                code: "compacted".into(),
                message: "The conversation was compacted.".into(),
            }),
            _ => {}
        }
    }

    fn on_stream(&mut self, m: &Value, out: &mut Vec<DriverEvent>) {
        let Some(ev) = m.get("event") else { return };
        let parent = parent_of(m);
        let msg_id = str_at(m, "api_message_id")
            .map(str::to_owned)
            .or_else(|| self.current_message.clone())
            .unwrap_or_default();
        match str_at(ev, "type") {
            Some("message_start") => {
                if let Some(id) = ev.pointer("/message/id").and_then(Value::as_str) {
                    self.current_message = Some(id.to_owned());
                }
            }
            Some("content_block_start") => {
                let index = ev.get("index").and_then(Value::as_u64).unwrap_or(0);
                let block_type = ev.pointer("/content_block/type").and_then(Value::as_str);
                let reasoning = match block_type {
                    Some("text") => false,
                    Some("thinking") => true,
                    _ => return,
                };
                self.streamed.insert(msg_id.clone());
                let item_id = ItemId(format!("{msg_id}:{index}"));
                let body = if reasoning {
                    ItemBody::Reasoning {
                        text: String::new(),
                    }
                } else {
                    ItemBody::Message {
                        text: String::new(),
                    }
                };
                let mut item = Item::new(item_id.clone(), ItemStatus::InProgress, body);
                item.parent = parent.clone();
                out.push(DriverEvent::ItemStarted(item));
                self.blocks.insert(
                    (msg_id, index),
                    OpenBlock {
                        item_id,
                        reasoning,
                        text: String::new(),
                        parent,
                    },
                );
            }
            Some("content_block_delta") => {
                let index = ev.get("index").and_then(Value::as_u64).unwrap_or(0);
                let Some(block) = self.blocks.get_mut(&(msg_id, index)) else {
                    return;
                };
                let delta = ev.get("delta").unwrap_or(&Value::Null);
                let text = match str_at(delta, "type") {
                    Some("text_delta") => str_at(delta, "text"),
                    Some("thinking_delta") => str_at(delta, "thinking"),
                    _ => None,
                };
                if let Some(t) = text.filter(|t| !t.is_empty()) {
                    block.text.push_str(t);
                    out.push(DriverEvent::ItemDelta {
                        item_id: block.item_id.clone(),
                        field: DeltaField::Text,
                        delta: t.to_owned(),
                    });
                }
            }
            Some("content_block_stop") => {
                let index = ev.get("index").and_then(Value::as_u64).unwrap_or(0);
                if let Some(b) = self.blocks.remove(&(msg_id, index)) {
                    let body = if b.reasoning {
                        ItemBody::Reasoning { text: b.text }
                    } else {
                        ItemBody::Message { text: b.text }
                    };
                    let mut item = Item::new(b.item_id, ItemStatus::Completed, body);
                    item.parent = b.parent;
                    out.push(DriverEvent::ItemCompleted(item));
                }
            }
            _ => {}
        }
    }

    fn on_assistant(&mut self, m: &Value, out: &mut Vec<DriverEvent>) {
        let parent = parent_of(m);
        let msg_id = m
            .pointer("/message/id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let streamed = self.streamed.contains(&msg_id);
        let Some(content) = m.pointer("/message/content").and_then(Value::as_array) else {
            return;
        };
        for (i, block) in content.iter().enumerate() {
            match str_at(block, "type") {
                Some(kind @ ("text" | "thinking")) if !streamed => {
                    // Not streamed (no partial messages): one complete item.
                    let text = str_at(block, kind).unwrap_or_default().to_owned();
                    let body = if kind == "thinking" {
                        ItemBody::Reasoning { text }
                    } else {
                        ItemBody::Message { text }
                    };
                    let mut item = Item::new(format!("{msg_id}:{i}"), ItemStatus::Completed, body);
                    item.parent = parent.clone();
                    out.push(DriverEvent::ItemStarted(Item {
                        status: ItemStatus::InProgress,
                        ..item.clone()
                    }));
                    out.push(DriverEvent::ItemCompleted(item));
                }
                Some("tool_use") => {
                    let Some(id) = str_at(block, "id") else {
                        continue;
                    };
                    if self.tools.contains_key(id) {
                        continue;
                    }
                    let name = str_at(block, "name").unwrap_or("tool");
                    let input = block.get("input").cloned().unwrap_or(Value::Null);
                    let mut item = tool_item(id, name, &input);
                    item.parent = parent.clone();
                    out.push(DriverEvent::ItemStarted(item.clone()));
                    self.tools.insert(id.to_owned(), OpenTool { item });
                }
                _ => {}
            }
        }
    }

    fn on_user(&mut self, m: &Value, out: &mut Vec<DriverEvent>) {
        let Some(content) = m.pointer("/message/content").and_then(Value::as_array) else {
            return;
        };
        for block in content {
            if str_at(block, "type") != Some("tool_result") {
                continue;
            }
            let Some(id) = str_at(block, "tool_use_id") else {
                continue;
            };
            let Some(open) = self.tools.remove(id) else {
                continue;
            };
            let is_error = block
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let text = content_text(block.get("content"));
            let item = complete_tool(open.item, &text, is_error, m.get("tool_use_result"));
            out.push(DriverEvent::ItemCompleted(item));
        }
    }

    fn on_rate_limit(&mut self, m: &Value, out: &mut Vec<DriverEvent>) {
        let Some(info) = m.get("rate_limit_info") else {
            return;
        };
        let rl = rate_limit(info);
        if rl.limit_status == RateLimitStatus::Rejected {
            self.last_rejection = Some(rl.clone());
        }
        let id = str_at(m, "uuid")
            .map(|u| format!("rl_{u}"))
            .unwrap_or_else(|| clock::new_id("rl"));
        out.push(DriverEvent::ItemCompleted(Item::new(
            id,
            ItemStatus::Completed,
            ItemBody::RateLimit(rl),
        )));
    }

    fn on_result(&mut self, m: &Value, out: &mut Vec<DriverEvent>) {
        let answered: Vec<String> = m
            .get("user_message_uuids")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .or_else(|| str_at(m, "user_message_uuid").map(|u| vec![u.to_owned()]))
            .unwrap_or_default();
        if self.on_clear_result(m, &answered, out) {
            return;
        }
        let (status, failure) = classify_result(m, self.last_rejection.as_ref());
        let mut usage = usage(m);
        if let Some(total) = usage.cost_usd {
            usage.cost_usd = Some((total - self.cost_so_far).max(0.0));
            self.cost_so_far = total;
        }
        let id = str_at(m, "uuid")
            .map(|u| format!("usage_{u}"))
            .unwrap_or_else(|| clock::new_id("usage"));
        out.push(DriverEvent::ItemCompleted(Item::new(
            id,
            ItemStatus::Completed,
            ItemBody::Usage(usage.clone()),
        )));
        // A steered message the CLI runs as its own pass yields an extra result; the turn ends
        // when every message sent into it has been answered.
        // Unknown uuids (or none) answer everything, so a turn can never hang on bookkeeping.
        // Except a turn claude began by itself: it names its origin and answers no message, so
        // what was sent meanwhile is still to come.
        let own_turn = answered.is_empty() && is_own_turn(m);
        if self.awaiting.iter().any(|u| answered.contains(u)) {
            self.awaiting.retain(|u| !answered.contains(u));
        } else if !own_turn {
            self.awaiting.clear();
        }
        if self.awaiting.is_empty() || status != TurnStatus::Completed {
            self.awaiting.clear();
            self.turn_open = false;
            self.last_rejection = None;
            // Text cut off by an interrupt never gets its block stop.
            let open_status = if status == TurnStatus::Completed {
                ItemStatus::Completed
            } else {
                ItemStatus::Cancelled
            };
            let mut open: Vec<OpenBlock> = self.blocks.drain().map(|(_, b)| b).collect();
            open.sort_by(|a, b| a.item_id.cmp(&b.item_id));
            for b in open {
                let body = if b.reasoning {
                    ItemBody::Reasoning { text: b.text }
                } else {
                    ItemBody::Message { text: b.text }
                };
                let mut item = Item::new(b.item_id, open_status, body);
                item.parent = b.parent;
                out.push(DriverEvent::ItemCompleted(item));
            }
            // Tool uses left open by an interrupt never get a result.
            for (_, t) in self.tools.drain() {
                let mut item = t.item;
                item.status = ItemStatus::Cancelled;
                out.push(DriverEvent::ItemCompleted(item));
            }
            out.push(DriverEvent::TurnEnded {
                status,
                failure,
                usage: Some(usage),
            });
        }
    }

    /// Whether this `result` answers the clear, and not a turn.
    fn on_clear_result(
        &mut self,
        m: &Value,
        answered: &[String],
        out: &mut Vec<DriverEvent>,
    ) -> bool {
        let Some(clear) = &self.clear else {
            return false;
        };
        let ours = clear.opened.is_some()
            || clear.announced
            || answered.contains(&clear.uuid)
            || !self.turn_open;
        if !ours {
            return false;
        }
        if clear.announced {
            self.turn_open = false;
        }
        if let Some(total) = m.get("total_cost_usd").and_then(Value::as_f64) {
            self.cost_so_far = total;
        }
        match self.clear.take().and_then(|c| Some((c.opened?, c.mode))) {
            Some((native_id, mode)) => {
                self.session_id = Some(native_id.clone());
                out.push(DriverEvent::Cleared { native_id, mode });
                true
            }
            None => {
                out.push(DriverEvent::NotCleared {
                    message: str_at(m, "result")
                        .filter(|t| !t.trim().is_empty())
                        .unwrap_or("claude did not open a new conversation")
                        .to_owned(),
                });
                // A turn that is still open ends with this result.
                !self.turn_open
            }
        }
    }

    fn on_control_request(
        &mut self,
        m: &Value,
        out: &mut Vec<DriverEvent>,
    ) -> Option<(String, PendingPermission)> {
        let key = str_at(m, "request_id")?.to_owned();
        let req = m.get("request")?;
        if str_at(req, "subtype") != Some("can_use_tool") {
            return None;
        }
        let mut ask = ask_from_permission(req);
        let pending = PendingPermission {
            tool_name: str_at(req, "tool_name").unwrap_or_default().to_owned(),
            input: req.get("input").cloned().unwrap_or(json!({})),
            suggestions: req
                .get("permission_suggestions")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            tool_use_id: str_at(req, "tool_use_id").map(str::to_owned),
        };
        if let Ask::Approval(a) = &mut ask {
            a.session_updates = session_permissions(&pending, None);
        }
        out.push(DriverEvent::Request {
            key: key.clone(),
            ask,
        });
        Some((key, pending))
    }
}

/// The `result` of a turn that a background task caused.
fn is_own_turn(m: &Value) -> bool {
    m.pointer("/origin/kind").and_then(Value::as_str) == Some("task-notification")
}

fn str_at<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

fn parent_of(m: &Value) -> Option<ItemId> {
    str_at(m, "parent_tool_use_id").map(ItemId::from)
}

fn content_text(c: Option<&Value>) -> String {
    match c {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(a)) => a
            .iter()
            .filter_map(|b| str_at(b, "text"))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn split_mcp(name: &str) -> Option<(&str, &str)> {
    let rest = name.strip_prefix("mcp__")?;
    rest.split_once("__")
}

/// A tool use as an item, before its result.
pub fn tool_item(id: &str, name: &str, input: &Value) -> Item {
    let s = |k: &str| str_at(input, k).map(str::to_owned);
    let body = match name {
        "Bash" => ItemBody::Command {
            command: s("command").unwrap_or_default(),
            cwd: None,
            description: s("description"),
            output: String::new(),
            exit_code: None,
        },
        "Edit" | "MultiEdit" => ItemBody::FileChange {
            changes: vec![FileChange {
                path: s("file_path").unwrap_or_default(),
                kind: FileChangeKind::Update,
                diff: edit_diff(input),
            }],
        },
        "Write" => ItemBody::FileChange {
            changes: vec![FileChange {
                path: s("file_path").unwrap_or_default(),
                kind: FileChangeKind::Add,
                diff: None,
            }],
        },
        "NotebookEdit" => ItemBody::FileChange {
            changes: vec![FileChange {
                path: s("notebook_path").unwrap_or_default(),
                kind: FileChangeKind::Update,
                diff: None,
            }],
        },
        "WebFetch" => ItemBody::Web {
            action: WebAction::Fetch,
            query: s("prompt"),
            url: s("url"),
            output: None,
        },
        "WebSearch" => ItemBody::Web {
            action: WebAction::Search,
            query: s("query"),
            url: None,
            output: None,
        },
        "TodoWrite" => ItemBody::Plan {
            entries: input
                .get("todos")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .map(|t| PlanEntry {
                            text: str_at(t, "content").unwrap_or_default().to_owned(),
                            status: match str_at(t, "status") {
                                Some("completed") => PlanStatus::Completed,
                                Some("in_progress") => PlanStatus::InProgress,
                                _ => PlanStatus::Pending,
                            },
                        })
                        .collect()
                })
                .unwrap_or_default(),
        },
        "Task" | "Agent" => ItemBody::Subagent {
            description: s("description"),
            agent_type: s("subagent_type"),
            output: None,
        },
        other => match split_mcp(other) {
            Some((server, tool)) => ItemBody::Tool {
                name: tool.to_owned(),
                server: Some(server.to_owned()),
                input: input.clone(),
                output: None,
            },
            None => ItemBody::Tool {
                name: other.to_owned(),
                server: None,
                input: input.clone(),
                output: None,
            },
        },
    };
    Item::new(id, ItemStatus::InProgress, body)
}

/// A minimal unified-style diff for an Edit's old/new strings.
fn edit_diff(input: &Value) -> Option<String> {
    let mut d = String::new();
    let mut push = |old: &str, new: &str| {
        for l in old.lines() {
            d.push_str(&format!("-{l}\n"));
        }
        for l in new.lines() {
            d.push_str(&format!("+{l}\n"));
        }
    };
    if let (Some(o), Some(n)) = (str_at(input, "old_string"), str_at(input, "new_string")) {
        push(o, n);
    }
    if let Some(edits) = input.get("edits").and_then(Value::as_array) {
        for e in edits {
            push(
                str_at(e, "old_string").unwrap_or_default(),
                str_at(e, "new_string").unwrap_or_default(),
            );
        }
    }
    (!d.is_empty()).then_some(d)
}

/// Render claude's `structuredPatch` hunks as a unified diff.
fn structured_patch(v: &Value) -> Option<String> {
    let hunks = v.as_array().filter(|a| !a.is_empty())?;
    let mut d = String::new();
    for h in hunks {
        let n = |k: &str| h.get(k).and_then(Value::as_u64).unwrap_or(0);
        d.push_str(&format!(
            "@@ -{},{} +{},{} @@\n",
            n("oldStart"),
            n("oldLines"),
            n("newStart"),
            n("newLines")
        ));
        for l in h
            .get("lines")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(l) = l.as_str() {
                d.push_str(l);
                d.push('\n');
            }
        }
    }
    Some(d)
}

/// Fill in a tool item from its result.
pub fn complete_tool(mut item: Item, text: &str, is_error: bool, extra: Option<&Value>) -> Item {
    item.status = if is_error {
        ItemStatus::Failed
    } else {
        ItemStatus::Completed
    };
    let extra = extra.filter(|v| v.is_object());
    match &mut item.body {
        ItemBody::Command {
            output, exit_code, ..
        } => {
            let (stdout, stderr) = extra
                .map(|x| {
                    (
                        str_at(x, "stdout").unwrap_or(""),
                        str_at(x, "stderr").unwrap_or(""),
                    )
                })
                .unwrap_or(("", ""));
            *output = if !stdout.is_empty() || !stderr.is_empty() {
                format!(
                    "{stdout}{}{stderr}",
                    if !stdout.is_empty() && !stderr.is_empty() {
                        "\n"
                    } else {
                        ""
                    }
                )
            } else {
                text.to_owned()
            };
            *exit_code = if is_error {
                text.strip_prefix("Exit code ")
                    .and_then(|r| r.split_whitespace().next())
                    .and_then(|n| n.parse().ok())
            } else {
                Some(0)
            };
        }
        ItemBody::FileChange { changes } => {
            if let (Some(x), Some(c)) = (extra, changes.first_mut()) {
                match str_at(x, "type") {
                    Some("create") => c.kind = FileChangeKind::Add,
                    Some("update") => c.kind = FileChangeKind::Update,
                    _ => {}
                }
                if let Some(p) = x.get("structuredPatch").and_then(structured_patch) {
                    c.diff = Some(p);
                } else if c.kind == FileChangeKind::Add
                    && let Some(content) = str_at(x, "content")
                {
                    c.diff = Some(content.lines().map(|l| format!("+{l}\n")).collect());
                }
            }
        }
        ItemBody::Tool { output, .. }
        | ItemBody::Web { output, .. }
        | ItemBody::Subagent { output, .. } => {
            *output = Some(text.to_owned());
        }
        _ => {}
    }
    item
}

/// A `can_use_tool` request as an approval or a question.
pub fn ask_from_permission(req: &Value) -> Ask {
    let tool = str_at(req, "tool_name").unwrap_or("tool");
    let input = req.get("input").cloned().unwrap_or(json!({}));
    let item_id = str_at(req, "tool_use_id").map(ItemId::from);
    if tool == "AskUserQuestion" {
        let questions = input
            .get("questions")
            .and_then(Value::as_array)
            .map(|qs| {
                qs.iter()
                    .map(|q| QuestionPrompt {
                        question: str_at(q, "question").unwrap_or_default().to_owned(),
                        header: str_at(q, "header").map(str::to_owned),
                        options: q
                            .get("options")
                            .and_then(Value::as_array)
                            .map(|os| {
                                os.iter()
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
        return Ask::Question(Question { questions, item_id });
    }
    let s = |k: &str| str_at(&input, k).map(str::to_owned);
    let (kind, title) = match tool {
        "Bash" => (
            ApprovalKind::Command,
            format!(
                "Run `{}`",
                s("command")
                    .unwrap_or_default()
                    .lines()
                    .next()
                    .unwrap_or_default()
            ),
        ),
        "Edit" | "MultiEdit" | "Write" | "NotebookEdit" => (
            ApprovalKind::File,
            format!(
                "{tool} {}",
                s("file_path")
                    .or_else(|| s("notebook_path"))
                    .unwrap_or_default()
            ),
        ),
        "WebFetch" => (
            ApprovalKind::Network,
            format!("Fetch {}", s("url").unwrap_or_default()),
        ),
        "WebSearch" => (
            ApprovalKind::Network,
            format!("Search the web for {}", s("query").unwrap_or_default()),
        ),
        other => (
            ApprovalKind::Tool,
            str_at(req, "title")
                .or_else(|| str_at(req, "display_name"))
                .unwrap_or(other)
                .to_owned(),
        ),
    };
    Ask::Approval(Approval {
        approval_kind: kind,
        title,
        detail: str_at(req, "description").map(str::to_owned),
        tool_name: tool.to_owned(),
        input,
        item_id,
        blocked_path: str_at(req, "blocked_path").map(str::to_owned),
        reason: str_at(req, "decision_reason").map(str::to_owned),
        session_updates: Vec::new(),
    })
}

/// The `can_use_tool` answer (the `response` field of a success control_response).
pub fn permission_response(p: &PendingPermission, d: &Decision) -> Value {
    let mut r = Map::new();
    match d {
        Decision::Allow | Decision::AllowForSession { .. } | Decision::Answer { .. } => {
            r.insert("behavior".into(), json!("allow"));
            let mut input = p.input.clone();
            if let (Decision::Answer { answers }, Some(obj)) = (d, input.as_object_mut()) {
                obj.insert("answers".into(), json!(answers));
            }
            r.insert("updatedInput".into(), input);
            if let Decision::AllowForSession { rule } = d {
                r.insert(
                    "updatedPermissions".into(),
                    Value::Array(session_permissions(p, rule.as_deref())),
                );
            }
        }
        Decision::Deny { message } | Decision::DenyAndStop { message } => {
            r.insert("behavior".into(), json!("deny"));
            r.insert(
                "message".into(),
                json!(
                    message
                        .clone()
                        .unwrap_or_else(|| "The user declined this tool use.".into())
                ),
            );
            if matches!(d, Decision::DenyAndStop { .. }) {
                r.insert("interrupt".into(), json!(true));
            }
        }
    }
    if let Some(id) = &p.tool_use_id {
        r.insert("toolUseID".into(), json!(id));
    }
    Value::Object(r)
}

/// `permissionMode` of `system/init` and `system/status`. A mode auriga does not know is skipped.
fn mode_in(m: &Value) -> Option<ClaudePermissionMode> {
    serde_json::from_value(m.get("permissionMode")?.clone()).ok()
}

/// Permission updates for "allow for session", always scoped to the session (never written
/// to the user's settings files).
fn session_permissions(p: &PendingPermission, rule: Option<&str>) -> Vec<Value> {
    if let Some(rule) = rule {
        let (tool, content) = match rule.split_once('(') {
            Some((t, rest)) => (t, rest.strip_suffix(')').map(str::to_owned)),
            None => (rule, None),
        };
        let mut r = json!({ "toolName": tool });
        if let Some(c) = content {
            r["ruleContent"] = json!(c);
        }
        return vec![
            json!({ "type": "addRules", "rules": [r], "behavior": "allow", "destination": "session" }),
        ];
    }
    let scoped: Vec<Value> = p
        .suggestions
        .iter()
        .filter(|s| s.is_object())
        .cloned()
        .map(|mut s| {
            s["destination"] = json!("session");
            s
        })
        .collect();
    if scoped.is_empty() {
        vec![
            json!({ "type": "addRules", "rules": [{ "toolName": p.tool_name }], "behavior": "allow", "destination": "session" }),
        ]
    } else {
        scoped
    }
}

fn rate_limit(info: &Value) -> RateLimit {
    let status = |v: Option<&str>| match v {
        Some("rejected") => RateLimitStatus::Rejected,
        Some("allowed_warning") => RateLimitStatus::Warning,
        _ => RateLimitStatus::Allowed,
    };
    let reset = |v: Option<&Value>| v.and_then(Value::as_i64).and_then(clock::from_unix);
    let pct = |v: Option<&Value>| {
        v.and_then(Value::as_f64)
            .map(|u| (u * 1000.0).round() / 10.0)
    };
    let mut windows: Vec<RateWindow> = info
        .get("unifiedWindows")
        .and_then(Value::as_object)
        .map(|w| {
            w.iter()
                .map(|(name, v)| RateWindow {
                    window: name.clone(),
                    status: status(str_at(v, "status")),
                    used_percent: pct(v.get("utilization")),
                    reset_at: reset(v.get("resetsAt")),
                })
                .collect()
        })
        .unwrap_or_default();
    if let Some(name) = str_at(info, "rateLimitType")
        && !windows.iter().any(|w| w.window == name)
    {
        windows.push(RateWindow {
            window: name.to_owned(),
            status: status(str_at(info, "status")),
            used_percent: pct(info.get("utilization")),
            reset_at: reset(info.get("resetsAt")),
        });
    }
    RateLimit {
        limit_status: status(str_at(info, "status")),
        windows,
    }
}

fn usage(m: &Value) -> Usage {
    let u = m.get("usage").unwrap_or(&Value::Null);
    let n = |k: &str| u.get(k).and_then(Value::as_u64).unwrap_or(0);
    Usage {
        model: m
            .get("modelUsage")
            .and_then(Value::as_object)
            .and_then(|o| o.keys().next().cloned()),
        input_tokens: n("input_tokens"),
        output_tokens: n("output_tokens"),
        cache_read_tokens: n("cache_read_input_tokens"),
        cache_write_tokens: n("cache_creation_input_tokens"),
        cost_usd: m.get("total_cost_usd").and_then(Value::as_f64),
        duration_ms: m.get("duration_ms").and_then(Value::as_u64),
    }
}

/// Turn status and failure class from a `result` message.
pub fn classify_result(m: &Value, rejection: Option<&RateLimit>) -> (TurnStatus, Option<Failure>) {
    let reason = str_at(m, "terminal_reason");
    if matches!(reason, Some("aborted_tools" | "aborted_streaming")) {
        return (TurnStatus::Interrupted, None);
    }
    let is_error = m.get("is_error").and_then(Value::as_bool).unwrap_or(false);
    let api_status = m.get("api_error_status").and_then(Value::as_u64);
    if str_at(m, "subtype") == Some("success") && !is_error && api_status.is_none() {
        return (TurnStatus::Completed, None);
    }
    let mut text: Vec<String> = m
        .get("errors")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|e| e.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    if let Some(r) = str_at(m, "result") {
        text.push(r.to_owned());
    }
    let joined = text.join("\n");
    let message = if joined.trim().is_empty() {
        format!(
            "claude ended the turn with {}",
            str_at(m, "subtype").unwrap_or("an error")
        )
    } else {
        joined.clone()
    };
    (
        TurnStatus::Failed,
        Some(classify_text(&message, api_status, reason, rejection)),
    )
}

/// Failure class from error text and hints.
pub fn classify_text(
    message: &str,
    api_status: Option<u64>,
    terminal_reason: Option<&str>,
    rejection: Option<&RateLimit>,
) -> Failure {
    let lower = message.to_lowercase();
    if lower.contains("no conversation found") {
        return Failure::new(FailureClass::ResumeLost, message);
    }
    let limited = rejection.is_some()
        || api_status == Some(429)
        || matches!(
            terminal_reason,
            Some("blocking_limit" | "rapid_refill_breaker")
        )
        || lower.contains("usage limit")
        || lower.contains("limit reached")
        || lower.contains("rate_limit_error");
    if limited {
        let reset_at = rejection.and_then(|r| {
            r.windows
                .iter()
                .filter(|w| w.status == RateLimitStatus::Rejected)
                .filter_map(|w| w.reset_at.clone())
                .max()
        });
        return Failure::new(FailureClass::UsageLimit, message).with_reset_at(reset_at);
    }
    if matches!(api_status, Some(401 | 403))
        || lower.contains("/login")
        || lower.contains("not logged in")
        || lower.contains("invalid api key")
        || lower.contains("authentication")
        || lower.contains("oauth token")
    {
        return Failure::new(FailureClass::Auth, message);
    }
    Failure::new(FailureClass::ProviderError, message)
}
