//! Pure mapping from `codex app-server` notifications and server requests (one thread) to
//! auriga's normalised events, and from auriga decisions back to codex responses.
//! No I/O: fed one parsed message at a time, tested against recorded fixtures.

use auriga_core::DriverEvent;
use auriga_core::clock;
use auriga_protocol::*;
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

/// What a server request needs to be answered later.
#[derive(Debug, Clone, PartialEq)]
pub enum Pending {
    /// `item/commandExecution/requestApproval`; `session_ok` when codex offers `acceptForSession`.
    Command { session_ok: bool },
    /// `item/fileChange/requestApproval`.
    File,
    /// `item/permissions/requestApproval`: the profile asked for.
    Permissions { requested: Value },
    /// `item/tool/requestUserInput`: (question text, question id).
    Question { ids: Vec<(String, String)> },
    /// `mcpServer/elicitation/request`.
    Elicitation { mode: String },
}

impl Pending {
    /// Whether codex itself stops the turn on the `deny_and_stop` answer (`cancel`); otherwise
    /// the driver interrupts the turn after answering.
    pub fn cancels_turn(&self) -> bool {
        matches!(
            self,
            Self::Command { .. } | Self::File | Self::Elicitation { .. }
        )
    }
}

/// Token totals of the thread (codex reports cumulative totals per thread).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct Tokens {
    input: u64,
    cached: u64,
    cache_write: u64,
    output: u64,
}

impl Tokens {
    fn from(v: &Value) -> Self {
        let n = |k: &str| v.get(k).and_then(Value::as_u64).unwrap_or(0);
        Self {
            input: n("inputTokens"),
            cached: n("cachedInputTokens"),
            cache_write: n("cacheWriteInputTokens"),
            output: n("outputTokens"),
        }
    }

    fn minus(self, o: Self) -> Self {
        Self {
            input: self.input.saturating_sub(o.input),
            cached: self.cached.saturating_sub(o.cached),
            cache_write: self.cache_write.saturating_sub(o.cache_write),
            output: self.output.saturating_sub(o.output),
        }
    }
}

/// Per-thread mapper state.
pub struct Mapper {
    cwd: PathBuf,
    allow_dirs: Vec<String>,
    model: Option<String>,
    turn: Option<String>,
    /// In-progress items by codex id, in start order.
    open: Vec<(String, Item)>,
    plan: Option<Item>,
    /// The thread's token totals as last reported, and at the start of the running turn.
    total: Option<Tokens>,
    baseline: Option<Tokens>,
    /// The last rate-limit snapshot seen (account-wide) and the last one emitted in this thread.
    limits: Option<RateLimit>,
    emitted_limits: Option<RateLimit>,
    last_error: Option<Value>,
}

impl Mapper {
    pub fn new(cwd: impl Into<PathBuf>, allow_dirs: Vec<String>) -> Self {
        Self {
            cwd: cwd.into(),
            allow_dirs,
            model: None,
            turn: None,
            open: Vec::new(),
            plan: None,
            total: None,
            baseline: None,
            limits: None,
            emitted_limits: None,
            last_error: None,
        }
    }

    pub fn set_model(&mut self, model: Option<String>) {
        if model.is_some() {
            self.model = model;
        }
    }

    /// The running turn's codex id.
    pub fn turn(&self) -> Option<&str> {
        self.turn.as_deref()
    }

    /// `turn/start` answered with this turn id (`turn/started` may come before or after).
    pub fn turn_started(&mut self, turn_id: &str) {
        if self.turn.as_deref() != Some(turn_id) {
            self.turn = Some(turn_id.to_owned());
            self.baseline = self.total;
            self.last_error = None;
            self.emitted_limits = None;
        }
    }

    /// An account-wide `account/rateLimits/updated` (or a `rateLimits/read` result). Emitted as a
    /// `rate_limit` item only while a turn runs and only when it changed.
    pub fn on_rate_limits(&mut self, snapshot: &Value) -> Vec<DriverEvent> {
        let Some(rl) = rate_limit(snapshot) else {
            return Vec::new();
        };
        self.limits = Some(rl.clone());
        if self.turn.is_none() || self.emitted_limits.as_ref() == Some(&rl) {
            return Vec::new();
        }
        self.emitted_limits = Some(rl.clone());
        vec![DriverEvent::ItemCompleted(Item::new(
            clock::new_id("rl"),
            ItemStatus::Completed,
            ItemBody::RateLimit(rl),
        ))]
    }

    /// Map one notification for this thread.
    pub fn on_notification(&mut self, method: &str, p: &Value) -> Vec<DriverEvent> {
        let mut out = Vec::new();
        match method {
            "turn/started" => {
                if let Some(id) = p.pointer("/turn/id").and_then(Value::as_str) {
                    self.turn_started(id);
                }
            }
            "item/started" => {
                if let Some(item) = p.get("item")
                    && let Some(mapped) = self.map_item(item, ItemStatus::InProgress)
                {
                    let id = mapped.id.0.clone();
                    if !self.open.iter().any(|(k, _)| *k == id) {
                        self.open.push((id, mapped.clone()));
                        out.push(DriverEvent::ItemStarted(mapped));
                    }
                }
            }
            "item/completed" => {
                if let Some(item) = p.get("item") {
                    self.complete_item(item, &mut out);
                }
            }
            "item/agentMessage/delta" | "item/plan/delta" => {
                self.delta(p, DeltaField::Text, false, &mut out);
            }
            "item/reasoning/summaryTextDelta" | "item/reasoning/textDelta" => {
                self.delta(p, DeltaField::Text, true, &mut out);
            }
            "item/commandExecution/outputDelta" => {
                self.delta(p, DeltaField::Output, false, &mut out);
            }
            "item/fileChange/patchUpdated" => {
                let id = str_at(p, "itemId").unwrap_or_default();
                if let Some((_, item)) = self.open.iter_mut().find(|(k, _)| k == id) {
                    item.body = ItemBody::FileChange {
                        changes: file_changes(p.get("changes")),
                    };
                    out.push(DriverEvent::ItemUpdated(item.clone()));
                }
            }
            "turn/plan/updated" => {
                let entries: Vec<PlanEntry> = p
                    .get("plan")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .map(|s| PlanEntry {
                        text: str_at(s, "step").unwrap_or_default().to_owned(),
                        status: match str_at(s, "status") {
                            Some("completed") => PlanStatus::Completed,
                            Some("inProgress") => PlanStatus::InProgress,
                            _ => PlanStatus::Pending,
                        },
                    })
                    .collect();
                match &mut self.plan {
                    Some(item) => {
                        item.body = ItemBody::Plan { entries };
                        out.push(DriverEvent::ItemUpdated(item.clone()));
                    }
                    None => {
                        let id = format!("plan_{}", str_at(p, "turnId").unwrap_or("turn"));
                        let item =
                            Item::new(id, ItemStatus::InProgress, ItemBody::Plan { entries });
                        out.push(DriverEvent::ItemStarted(item.clone()));
                        self.plan = Some(item);
                    }
                }
            }
            "thread/tokenUsage/updated" => {
                if let Some(t) = p.pointer("/tokenUsage/total") {
                    let total = Tokens::from(t);
                    if self.turn.is_some() && self.baseline.is_none() {
                        // First report after a (re)start: the totals include earlier turns.
                        let last = p
                            .pointer("/tokenUsage/last")
                            .map(Tokens::from)
                            .unwrap_or_default();
                        self.baseline = Some(total.minus(last));
                    }
                    self.total = Some(total);
                }
            }
            "error" => {
                let will_retry = p.get("willRetry").and_then(Value::as_bool).unwrap_or(false);
                if will_retry {
                    let msg = p
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .unwrap_or("retrying");
                    out.push(DriverEvent::Notice {
                        level: NoticeLevel::Warning,
                        code: "api_retry".into(),
                        message: format!("codex is retrying: {msg}"),
                    });
                } else {
                    self.last_error = p.get("error").cloned();
                }
            }
            "thread/compacted" => out.push(DriverEvent::Notice {
                level: NoticeLevel::Info,
                code: "compacted".into(),
                message: "The conversation was compacted.".into(),
            }),
            "model/rerouted" => {
                if let Some(m) = str_at(p, "toModel").or_else(|| str_at(p, "model")) {
                    self.model = Some(m.to_owned());
                }
            }
            "turn/completed" => self.turn_completed(p, &mut out),
            _ => {}
        }
        out
    }

    fn delta(&mut self, p: &Value, field: DeltaField, reasoning: bool, out: &mut Vec<DriverEvent>) {
        let (Some(id), Some(delta)) = (str_at(p, "itemId"), str_at(p, "delta")) else {
            return;
        };
        if delta.is_empty() {
            return;
        }
        let pos = match self.open.iter().position(|(k, _)| k == id) {
            Some(i) => i,
            None => {
                // A delta before its item/started: open it.
                let body = if reasoning {
                    ItemBody::Reasoning {
                        text: String::new(),
                    }
                } else if field == DeltaField::Output {
                    ItemBody::Command {
                        command: String::new(),
                        cwd: None,
                        description: None,
                        output: String::new(),
                        exit_code: None,
                    }
                } else {
                    ItemBody::Message {
                        text: String::new(),
                    }
                };
                let item = Item::new(id, ItemStatus::InProgress, body);
                out.push(DriverEvent::ItemStarted(item.clone()));
                self.open.push((id.to_owned(), item));
                self.open.len() - 1
            }
        };
        let item = &mut self.open[pos].1;
        match &mut item.body {
            ItemBody::Message { text } | ItemBody::Reasoning { text } => text.push_str(delta),
            ItemBody::Command { output, .. } => output.push_str(delta),
            _ => {}
        }
        out.push(DriverEvent::ItemDelta {
            item_id: ItemId::from(id),
            field,
            delta: delta.to_owned(),
        });
    }

    fn complete_item(&mut self, raw: &Value, out: &mut Vec<DriverEvent>) {
        if str_at(raw, "type") == Some("contextCompaction") {
            out.push(DriverEvent::Notice {
                level: NoticeLevel::Info,
                code: "compacted".into(),
                message: "The conversation was compacted.".into(),
            });
            return;
        }
        let status = item_status(raw);
        let Some(mut item) = self.map_item(raw, status) else {
            return;
        };
        let prior = self
            .open
            .iter()
            .position(|(k, _)| *k == item.id.0)
            .map(|i| self.open.remove(i).1);
        if let Some(prior) = &prior {
            // Keep streamed text when the final item carries none (reasoning is often empty).
            match (&mut item.body, &prior.body) {
                (ItemBody::Message { text }, ItemBody::Message { text: streamed })
                | (ItemBody::Reasoning { text }, ItemBody::Reasoning { text: streamed })
                    if text.is_empty() =>
                {
                    *text = streamed.clone();
                }
                (
                    ItemBody::Command { output, .. },
                    ItemBody::Command {
                        output: streamed, ..
                    },
                ) if output.is_empty() => *output = streamed.clone(),
                _ => {}
            }
        } else {
            out.push(DriverEvent::ItemStarted(Item {
                status: ItemStatus::InProgress,
                ..item.clone()
            }));
        }
        out.push(DriverEvent::ItemCompleted(item));
    }

    fn turn_completed(&mut self, p: &Value, out: &mut Vec<DriverEvent>) {
        let turn = p.get("turn").unwrap_or(&Value::Null);
        let (status, failure) = classify_turn(
            str_at(turn, "status"),
            turn.get("error")
                .filter(|e| !e.is_null())
                .or(self.last_error.as_ref()),
            self.limits.as_ref(),
        );
        let open_status = if status == TurnStatus::Completed {
            ItemStatus::Completed
        } else {
            ItemStatus::Cancelled
        };
        for (_, mut item) in self.open.drain(..) {
            item.status = match item.body {
                ItemBody::Message { .. } | ItemBody::Reasoning { .. } => open_status,
                _ => ItemStatus::Cancelled,
            };
            out.push(DriverEvent::ItemCompleted(item));
        }
        if let Some(mut plan) = self.plan.take() {
            plan.status = ItemStatus::Completed;
            out.push(DriverEvent::ItemCompleted(plan));
        }
        let used = match (self.total, self.baseline) {
            (Some(t), Some(b)) => t.minus(b),
            (Some(t), None) => t,
            _ => Tokens::default(),
        };
        let usage = Usage {
            model: self.model.clone(),
            input_tokens: used.input.saturating_sub(used.cached),
            output_tokens: used.output,
            cache_read_tokens: used.cached,
            cache_write_tokens: used.cache_write,
            cost_usd: None,
            duration_ms: turn.get("durationMs").and_then(Value::as_u64),
        };
        let turn_id = str_at(turn, "id").unwrap_or("turn");
        out.push(DriverEvent::ItemCompleted(Item::new(
            format!("usage_{turn_id}"),
            ItemStatus::Completed,
            ItemBody::Usage(usage.clone()),
        )));
        out.push(DriverEvent::TurnEnded {
            status,
            failure,
            usage: Some(usage),
        });
        self.turn = None;
        self.baseline = self.total;
        self.last_error = None;
    }

    /// A codex `ThreadItem` as an auriga item, or `None` for items auriga does not show.
    fn map_item(&self, it: &Value, status: ItemStatus) -> Option<Item> {
        let id = str_at(it, "id")?;
        let s = |k: &str| str_at(it, k).map(str::to_owned);
        let body = match str_at(it, "type")? {
            "userMessage" | "hookPrompt" | "functionCallOutput" | "contextCompaction" => {
                return None;
            }
            "agentMessage" | "plan" => ItemBody::Message {
                text: s("text").unwrap_or_default(),
            },
            "reasoning" => {
                let join = |k: &str| {
                    it.get(k)
                        .and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join("\n\n")
                        })
                        .unwrap_or_default()
                };
                let summary = join("summary");
                ItemBody::Reasoning {
                    text: if summary.is_empty() {
                        join("content")
                    } else {
                        summary
                    },
                }
            }
            "commandExecution" => ItemBody::Command {
                command: unwrap_shell(&s("command").unwrap_or_default()),
                cwd: s("cwd"),
                description: None,
                output: s("aggregatedOutput").unwrap_or_default(),
                exit_code: it.get("exitCode").and_then(Value::as_i64).map(|c| c as i32),
            },
            "fileChange" => ItemBody::FileChange {
                changes: file_changes(it.get("changes")),
            },
            "mcpToolCall" => ItemBody::Tool {
                name: s("tool").unwrap_or_default(),
                server: s("server"),
                input: it.get("arguments").cloned().unwrap_or(Value::Null),
                output: tool_output(it),
            },
            "dynamicToolCall" => ItemBody::Tool {
                name: s("tool").unwrap_or_default(),
                server: s("namespace"),
                input: it.get("arguments").cloned().unwrap_or(Value::Null),
                output: it.get("contentItems").filter(|v| !v.is_null()).map(|c| {
                    c.as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|x| str_at(x, "text"))
                        .collect::<Vec<_>>()
                        .join("\n")
                }),
            },
            "webSearch" => {
                let action = it.get("action").unwrap_or(&Value::Null);
                match str_at(action, "type") {
                    Some("openPage" | "findInPage") => ItemBody::Web {
                        action: WebAction::Fetch,
                        query: str_at(action, "pattern").map(str::to_owned),
                        url: str_at(action, "url").map(str::to_owned),
                        output: None,
                    },
                    _ => ItemBody::Web {
                        action: WebAction::Search,
                        query: str_at(action, "query")
                            .map(str::to_owned)
                            .or_else(|| s("query"))
                            .filter(|q| !q.is_empty()),
                        url: None,
                        output: None,
                    },
                }
            }
            "collabAgentToolCall" => ItemBody::Subagent {
                description: s("prompt"),
                agent_type: s("tool"),
                output: None,
            },
            "subAgentActivity" => ItemBody::Subagent {
                description: s("agentPath"),
                agent_type: s("kind"),
                output: None,
            },
            other => ItemBody::Tool {
                name: other.to_owned(),
                server: None,
                input: it.clone(),
                output: None,
            },
        };
        Some(Item::new(id, status, body))
    }

    /// A server request for this thread as an auriga request, with what is needed to answer it.
    /// `None` for requests auriga does not surface (the caller answers them with an error).
    pub fn on_request(&self, method: &str, p: &Value) -> Option<(Ask, Pending)> {
        let item_id = str_at(p, "itemId").map(ItemId::from);
        let reason = str_at(p, "reason").map(str::to_owned);
        match method {
            "item/commandExecution/requestApproval" => {
                let raw = str_at(p, "command").unwrap_or_default();
                let command = unwrap_shell(raw);
                let network = p
                    .get("networkApprovalContext")
                    .is_some_and(|v| !v.is_null());
                let session_ok = p
                    .get("availableDecisions")
                    .and_then(Value::as_array)
                    .is_none_or(|a| a.iter().any(|d| d == "acceptForSession"));
                let title = match str_at(p, "kind") {
                    Some("writeStdin") => format!(
                        "Send input to `{}`",
                        command.lines().next().unwrap_or_default()
                    ),
                    _ if network => match p.pointer("/networkApprovalContext/host") {
                        Some(Value::String(h)) => format!("Allow network access to {h}"),
                        _ => "Allow network access".to_owned(),
                    },
                    _ => format!("Run `{}`", command.lines().next().unwrap_or_default()),
                };
                let mut input = json!({ "command": command });
                if let Some(cwd) = str_at(p, "cwd") {
                    input["cwd"] = json!(cwd);
                }
                if raw != command {
                    input["raw_command"] = json!(raw);
                }
                if let Some(a) = p
                    .get("proposedExecpolicyAmendment")
                    .filter(|v| !v.is_null())
                {
                    input["proposed_rule"] = a.clone();
                }
                Some((
                    Ask::Approval(Approval {
                        approval_kind: if network {
                            ApprovalKind::Network
                        } else {
                            ApprovalKind::Command
                        },
                        title,
                        detail: reason.clone(),
                        tool_name: "shell".into(),
                        input,
                        item_id,
                        blocked_path: None,
                        reason,
                        session_updates: Vec::new(),
                    }),
                    Pending::Command { session_ok },
                ))
            }
            "item/fileChange/requestApproval" => {
                let changes = item_id
                    .as_ref()
                    .and_then(|id| self.open.iter().find(|(k, _)| *k == id.0))
                    .and_then(|(_, item)| match &item.body {
                        ItemBody::FileChange { changes } => Some(changes.clone()),
                        _ => None,
                    })
                    .unwrap_or_default();
                let paths: Vec<String> = changes.iter().map(|c| c.path.clone()).collect();
                let grant_root = str_at(p, "grantRoot").map(str::to_owned);
                // The policy checks one path: give it the one most likely outside the allowed
                // directories, so a multi-file patch is auto-allowed only when all are inside.
                let file_path = grant_root.clone().or_else(|| {
                    paths
                        .iter()
                        .find(|p| !self.inside(p))
                        .or(paths.first())
                        .cloned()
                });
                let title = match (&grant_root, paths.as_slice()) {
                    (Some(root), _) => format!("Allow writes under {root}"),
                    (None, []) => "Apply a patch".to_owned(),
                    (None, [one]) => format!("Edit {one}"),
                    (None, [one, rest @ ..]) => format!("Edit {one} and {} more", rest.len()),
                };
                let mut input = json!({ "paths": paths, "changes": changes_json(&changes) });
                if let Some(fp) = file_path {
                    input["file_path"] = json!(fp);
                }
                Some((
                    Ask::Approval(Approval {
                        approval_kind: ApprovalKind::File,
                        title,
                        detail: reason.clone(),
                        tool_name: "apply_patch".into(),
                        input,
                        item_id,
                        blocked_path: grant_root,
                        reason,
                        session_updates: Vec::new(),
                    }),
                    Pending::File,
                ))
            }
            "item/permissions/requestApproval" => {
                let requested = p.get("permissions").cloned().unwrap_or(json!({}));
                let network = requested.get("network").is_some_and(|v| !v.is_null());
                Some((
                    Ask::Approval(Approval {
                        approval_kind: if network {
                            ApprovalKind::Network
                        } else {
                            ApprovalKind::File
                        },
                        title: if network {
                            "Allow network access".into()
                        } else {
                            "Allow extra file access".into()
                        },
                        detail: reason.clone(),
                        tool_name: "permissions".into(),
                        input: requested.clone(),
                        item_id,
                        blocked_path: None,
                        reason,
                        session_updates: Vec::new(),
                    }),
                    Pending::Permissions { requested },
                ))
            }
            "item/tool/requestUserInput" => {
                let qs: Vec<&Value> = p
                    .get("questions")
                    .and_then(Value::as_array)
                    .map(|a| a.iter().collect())
                    .unwrap_or_default();
                let ids = qs
                    .iter()
                    .map(|q| {
                        (
                            str_at(q, "question").unwrap_or_default().to_owned(),
                            str_at(q, "id").unwrap_or_default().to_owned(),
                        )
                    })
                    .collect();
                let questions = qs
                    .iter()
                    .map(|q| {
                        let options: Vec<QuestionOption> = q
                            .get("options")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                            .map(|o| QuestionOption {
                                label: str_at(o, "label").unwrap_or_default().to_owned(),
                                description: str_at(o, "description")
                                    .filter(|d| !d.is_empty())
                                    .map(str::to_owned),
                            })
                            .collect();
                        QuestionPrompt {
                            question: str_at(q, "question").unwrap_or_default().to_owned(),
                            header: str_at(q, "header")
                                .filter(|h| !h.is_empty())
                                .map(str::to_owned),
                            free_text: options.is_empty()
                                || q.get("isOther").and_then(Value::as_bool).unwrap_or(false),
                            options,
                            multi_select: false,
                        }
                    })
                    .collect();
                Some((
                    Ask::Question(Question { questions, item_id }),
                    Pending::Question { ids },
                ))
            }
            "mcpServer/elicitation/request" => {
                let server = str_at(p, "serverName").unwrap_or("an MCP server");
                let message = str_at(p, "message").unwrap_or_default();
                Some((
                    Ask::Approval(Approval {
                        approval_kind: ApprovalKind::Tool,
                        title: format!("{server}: {message}"),
                        detail: str_at(p, "url").map(str::to_owned),
                        tool_name: format!("mcp:{server}"),
                        input: p.clone(),
                        item_id: None,
                        blocked_path: None,
                        reason: None,
                        session_updates: Vec::new(),
                    }),
                    Pending::Elicitation {
                        mode: str_at(p, "mode").unwrap_or("form").to_owned(),
                    },
                ))
            }
            _ => None,
        }
    }

    fn inside(&self, path: &str) -> bool {
        let policy = Policy {
            allow_dirs: self.allow_dirs.clone(),
            ..Policy::default()
        };
        auriga_core::policy::inside_allowed(&policy, &self.cwd, Path::new(path))
    }
}

/// The JSON-RPC `result` that answers a server request.
pub fn response(p: &Pending, d: &Decision) -> Value {
    match p {
        Pending::Command { session_ok } => json!({ "decision": match d {
            Decision::AllowForSession { .. } if *session_ok => "acceptForSession",
            Decision::Allow | Decision::AllowForSession { .. } | Decision::Answer { .. } => "accept",
            Decision::Deny { .. } => "decline",
            Decision::DenyAndStop { .. } => "cancel",
        }}),
        Pending::File => json!({ "decision": match d {
            Decision::AllowForSession { .. } => "acceptForSession",
            Decision::Allow | Decision::Answer { .. } => "accept",
            Decision::Deny { .. } => "decline",
            Decision::DenyAndStop { .. } => "cancel",
        }}),
        Pending::Permissions { requested } => {
            let granted: Map<String, Value> = if d.is_allow() {
                requested
                    .as_object()
                    .into_iter()
                    .flatten()
                    .filter(|(_, v)| !v.is_null())
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            } else {
                Map::new()
            };
            let scope = if matches!(d, Decision::AllowForSession { .. }) {
                "session"
            } else {
                "turn"
            };
            json!({ "permissions": granted, "scope": scope })
        }
        Pending::Question { ids } => {
            let mut answers = Map::new();
            if let Decision::Answer { answers: given } = d {
                for (question, id) in ids {
                    let a = given.get(question).or_else(|| given.get(id));
                    if let Some(a) = a {
                        answers.insert(id.clone(), json!({ "answers": [a] }));
                    }
                }
            }
            json!({ "answers": answers })
        }
        Pending::Elicitation { mode } => {
            let action = match d {
                Decision::Allow | Decision::AllowForSession { .. } | Decision::Answer { .. } => {
                    "accept"
                }
                Decision::Deny { .. } => "decline",
                Decision::DenyAndStop { .. } => "cancel",
            };
            let content = if action == "accept" && mode != "url" {
                json!({})
            } else {
                Value::Null
            };
            json!({ "action": action, "content": content, "_meta": null })
        }
    }
}

fn str_at<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

fn item_status(it: &Value) -> ItemStatus {
    match str_at(it, "status") {
        Some("failed") => ItemStatus::Failed,
        Some("declined") => ItemStatus::Declined,
        Some("inProgress") => ItemStatus::InProgress,
        _ => {
            if it.get("success").and_then(Value::as_bool) == Some(false) {
                ItemStatus::Failed
            } else {
                ItemStatus::Completed
            }
        }
    }
}

fn tool_output(it: &Value) -> Option<String> {
    if let Some(e) = it.pointer("/error/message").and_then(Value::as_str) {
        return Some(e.to_owned());
    }
    let r = it.get("result").filter(|v| !v.is_null())?;
    let text: Vec<&str> = r
        .get("content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|c| str_at(c, "text"))
        .collect();
    if text.is_empty() {
        r.get("structuredContent")
            .filter(|v| !v.is_null())
            .map(Value::to_string)
    } else {
        Some(text.join("\n"))
    }
}

/// codex `FileUpdateChange`s. An `add` carries the new content and a `delete` the old one; both
/// become unified-style `+`/`-` lines. An `update` already carries a unified diff.
fn file_changes(v: Option<&Value>) -> Vec<FileChange> {
    v.and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|c| {
            let diff = str_at(c, "diff").unwrap_or_default();
            let (kind, diff) = match c.pointer("/kind/type").and_then(Value::as_str) {
                Some("add") => (FileChangeKind::Add, prefix_lines(diff, '+')),
                Some("delete") => (FileChangeKind::Delete, prefix_lines(diff, '-')),
                _ => (FileChangeKind::Update, diff.to_owned()),
            };
            FileChange {
                path: str_at(c, "path").unwrap_or_default().to_owned(),
                kind,
                diff: (!diff.is_empty()).then_some(diff),
            }
        })
        .collect()
}

fn changes_json(changes: &[FileChange]) -> Value {
    serde_json::to_value(changes).unwrap_or(Value::Null)
}

fn prefix_lines(s: &str, p: char) -> String {
    s.lines().map(|l| format!("{p}{l}\n")).collect()
}

/// `/bin/zsh -lc 'git push'` → `git push`. codex wraps every command in the user's shell; the
/// policy (always_ask) and the UI want the command itself.
pub fn unwrap_shell(cmd: &str) -> String {
    let mut parts = cmd.splitn(3, ' ');
    let (Some(shell), Some(flag), Some(rest)) = (parts.next(), parts.next(), parts.next()) else {
        return cmd.to_owned();
    };
    let base = shell.rsplit('/').next().unwrap_or(shell);
    if !matches!(base, "zsh" | "bash" | "sh") || !matches!(flag, "-lc" | "-c") {
        return cmd.to_owned();
    }
    let rest = rest.trim();
    if rest.len() >= 2 && rest.starts_with('\'') && rest.ends_with('\'') {
        return rest[1..rest.len() - 1].replace("'\\''", "'");
    }
    if rest.len() >= 2 && rest.starts_with('"') && rest.ends_with('"') {
        let inner = &rest[1..rest.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\\'
                && let Some(&n) = chars.peek()
                && matches!(n, '"' | '\\' | '$' | '`')
            {
                out.push(n);
                chars.next();
                continue;
            }
            out.push(c);
        }
        return out;
    }
    rest.to_owned()
}

/// A codex `RateLimitSnapshot` as a `rate_limit` item.
pub fn rate_limit(s: &Value) -> Option<RateLimit> {
    let reached = s.get("rateLimitReachedType").is_some_and(|v| !v.is_null());
    let prefix = str_at(s, "limitId")
        .filter(|id| *id != "codex")
        .map(|id| format!("{id}:"))
        .unwrap_or_default();
    let windows: Vec<RateWindow> = ["primary", "secondary"]
        .iter()
        .filter_map(|k| s.get(*k).filter(|w| w.is_object()))
        .map(|w| {
            let used = w.get("usedPercent").and_then(Value::as_f64);
            let name = match w.get("windowDurationMins").and_then(Value::as_u64) {
                Some(300) => "five_hour".to_owned(),
                Some(1440) => "one_day".to_owned(),
                Some(10080) => "seven_day".to_owned(),
                Some(m) if m % 60 == 0 => format!("{}_hour", m / 60),
                Some(m) => format!("{m}_min"),
                None => "window".to_owned(),
            };
            RateWindow {
                window: format!("{prefix}{name}"),
                status: if used.is_some_and(|u| u >= 100.0) {
                    RateLimitStatus::Rejected
                } else {
                    RateLimitStatus::Allowed
                },
                used_percent: used,
                reset_at: w
                    .get("resetsAt")
                    .and_then(Value::as_i64)
                    .and_then(clock::from_unix),
            }
        })
        .collect();
    if windows.is_empty() && !reached {
        return None;
    }
    let limit_status = if reached
        || windows
            .iter()
            .any(|w| w.status == RateLimitStatus::Rejected)
    {
        RateLimitStatus::Rejected
    } else {
        RateLimitStatus::Allowed
    };
    Some(RateLimit {
        limit_status,
        windows,
    })
}

/// Turn status and failure from `turn/completed`'s `turn.status` and `turn.error` (or the last
/// `error` notification).
pub fn classify_turn(
    status: Option<&str>,
    error: Option<&Value>,
    limits: Option<&RateLimit>,
) -> (TurnStatus, Option<Failure>) {
    match status {
        Some("completed") => (TurnStatus::Completed, None),
        Some("interrupted") => (TurnStatus::Interrupted, None),
        _ => {
            let message = error
                .and_then(|e| str_at(e, "message"))
                .unwrap_or("codex ended the turn with an error");
            let info = error.and_then(|e| e.get("codexErrorInfo"));
            (
                TurnStatus::Failed,
                Some(classify_error(message, info, limits)),
            )
        }
    }
}

/// Failure class from a codex error message and its `codexErrorInfo`.
pub fn classify_error(message: &str, info: Option<&Value>, limits: Option<&RateLimit>) -> Failure {
    let lower = message.to_lowercase();
    let code = match info {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Object(o)) => o.keys().next().cloned().unwrap_or_default(),
        _ => String::new(),
    };
    let http = info
        .and_then(Value::as_object)
        .and_then(|o| o.values().next())
        .and_then(|v| v.get("httpStatusCode"))
        .and_then(Value::as_u64);
    if lower.contains("no rollout found")
        || lower.contains("thread not found")
        || lower.contains("invalid session id")
    {
        return Failure::new(FailureClass::ResumeLost, message);
    }
    if matches!(code.as_str(), "usageLimitExceeded" | "rateLimitExceeded")
        || http == Some(429)
        || lower.contains("usage limit")
        || lower.contains("rate limit")
    {
        let reset_at = limits.and_then(|r| {
            let rejected: Vec<&String> = r
                .windows
                .iter()
                .filter(|w| w.status == RateLimitStatus::Rejected)
                .filter_map(|w| w.reset_at.as_ref())
                .collect();
            rejected.into_iter().max().cloned()
        });
        return Failure::new(FailureClass::UsageLimit, message).with_reset_at(reset_at);
    }
    if code == "unauthorized"
        || matches!(http, Some(401 | 403))
        || lower.contains("log in")
        || lower.contains("login")
        || lower.contains("unauthorized")
        || lower.contains("authentication")
    {
        return Failure::new(FailureClass::Auth, message);
    }
    Failure::new(FailureClass::ProviderError, message)
}
