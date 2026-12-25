//! Human-readable rendering of the event stream.

use auriga_protocol::*;
use std::io::{IsTerminal, Write};

pub struct Renderer {
    color: bool,
    /// The message item whose text is streaming on the current line.
    streaming: Option<ItemId>,
    /// Items that received text deltas (their completion does not reprint the text).
    streamed: std::collections::HashSet<ItemId>,
    last_usage: Option<Usage>,
    /// Message items, whose text deltas are printed (reasoning deltas are not).
    messages: std::collections::HashSet<ItemId>,
}

const DIM: &str = "\x1b[2m";
const BOLD: &str = "\x1b[1m";
const RED: &str = "\x1b[31m";
const GREEN: &str = "\x1b[32m";
const YELLOW: &str = "\x1b[33m";
const CYAN: &str = "\x1b[36m";
const RESET: &str = "\x1b[0m";

impl Renderer {
    pub fn new() -> Self {
        Self {
            color: std::io::stdout().is_terminal(),
            streaming: None,
            streamed: Default::default(),
            last_usage: None,
            messages: Default::default(),
        }
    }

    fn paint(&self, style: &str, s: &str) -> String {
        if self.color {
            format!("{style}{s}{RESET}")
        } else {
            s.to_owned()
        }
    }

    /// End a streaming line before printing anything else.
    fn break_line(&mut self) {
        if self.streaming.take().is_some() {
            println!();
        }
    }

    fn line(&mut self, s: impl AsRef<str>) {
        self.break_line();
        println!("{}", s.as_ref());
    }

    pub fn event(&mut self, e: &Event) {
        match &e.body {
            EventBody::SessionCreated { info } => {
                let s = format!(
                    "session {} · {} · {} · policy {}{}",
                    info.id,
                    info.provider,
                    info.cwd,
                    info.policy.mode.as_str(),
                    info.model
                        .as_ref()
                        .map(|m| format!(" · {m}"))
                        .unwrap_or_default()
                );
                let s = self.paint(BOLD, &s);
                self.line(s);
            }
            // A request block already says it needs you.
            EventBody::SessionState {
                state: SessionState::NeedsYou,
                ..
            } => {}
            EventBody::SessionState { state, limited } => {
                let mut s = format!("  [{}]", state.as_str());
                if let Some(l) = limited {
                    s.push_str(&format!(
                        " limited until {}",
                        l.reset_at.as_deref().unwrap_or("?")
                    ));
                }
                let s = self.paint(DIM, &s);
                self.line(s);
            }
            EventBody::SessionNative { native_id, model } => {
                let s = format!(
                    "  native session {native_id}{}",
                    model
                        .as_ref()
                        .map(|m| format!(" ({m})"))
                        .unwrap_or_default()
                );
                let s = self.paint(DIM, &s);
                self.line(s);
            }
            EventBody::SessionSettings {
                model,
                effort,
                claude_permission_mode,
            } => {
                let set = [
                    model.as_deref(),
                    effort.as_deref(),
                    claude_permission_mode.map(|m| m.as_str()),
                ];
                let set: Vec<_> = set.into_iter().flatten().collect();
                let s = self.paint(DIM, &format!("  settings {}", set.join(" · ")));
                self.line(s);
            }
            EventBody::SessionNotice {
                level,
                code,
                message,
            } => {
                let style = match level {
                    NoticeLevel::Info => DIM,
                    NoticeLevel::Warning => YELLOW,
                    NoticeLevel::Error => RED,
                };
                let s = self.paint(style, &format!("  ! {code}: {message}"));
                self.line(s);
            }
            EventBody::TurnStarted { input } => {
                let first = input.text.lines().next().unwrap_or_default();
                let s = self.paint(BOLD, &format!("> {first}"));
                self.line(s);
            }
            EventBody::ItemStarted { item } => self.item_started(item),
            EventBody::ItemDelta {
                item_id,
                field,
                delta,
            } => {
                if *field == DeltaField::Text && self.messages.contains(item_id) {
                    if self.streaming.as_ref() != Some(item_id) {
                        self.break_line();
                        print!("  ");
                        self.streaming = Some(item_id.clone());
                    }
                    self.streamed.insert(item_id.clone());
                    print!("{}", delta.replace('\n', "\n  "));
                    let _ = std::io::stdout().flush();
                }
            }
            EventBody::ItemUpdated { .. } => {}
            EventBody::ItemCompleted { item } => self.item_completed(item),
            EventBody::TurnTerminal {
                status,
                failure,
                usage,
            } => {
                let usage = usage.clone().or_else(|| self.last_usage.take());
                let mut s = format!("= {}", status.as_str());
                if let Some(u) = &usage {
                    s.push_str(&format!(
                        " · {} in / {} out",
                        u.input_tokens + u.cache_read_tokens + u.cache_write_tokens,
                        u.output_tokens
                    ));
                    if let Some(c) = u.cost_usd {
                        s.push_str(&format!(" · ${c:.4} equivalent"));
                    }
                }
                if let Some(f) = failure {
                    s.push_str(&format!(
                        " · {}: {}",
                        f.class,
                        f.message.lines().next().unwrap_or_default()
                    ));
                    if let Some(r) = &f.reset_at {
                        s.push_str(&format!(" (resets {r})"));
                    }
                }
                let style = match status {
                    TurnStatus::Completed => GREEN,
                    TurnStatus::Interrupted => YELLOW,
                    TurnStatus::Failed => RED,
                };
                let s = self.paint(style, &s);
                self.line(s);
            }
        }
    }

    fn item_started(&mut self, item: &Item) {
        let indent = if item.parent.is_some() { "    " } else { "  " };
        match &item.body {
            ItemBody::Message { .. } => {
                self.messages.insert(item.id.clone());
            }
            ItemBody::Reasoning { .. } => {
                let s = self.paint(DIM, &format!("{indent}thinking…"));
                self.line(s);
            }
            ItemBody::Command { command, .. } => {
                let s = self.paint(CYAN, &format!("{indent}$ {}", first_line(command)));
                self.line(s);
            }
            ItemBody::FileChange { changes } => {
                for c in changes {
                    let s = self.paint(CYAN, &format!("{indent}edit {} {}", kind(c.kind), c.path));
                    self.line(s);
                }
            }
            ItemBody::Tool {
                name,
                server,
                input,
                ..
            } => {
                let name = match server {
                    Some(s) => format!("{s}/{name}"),
                    None => name.clone(),
                };
                let s = self.paint(
                    CYAN,
                    &format!("{indent}tool {name} {}", short(&input.to_string(), 100)),
                );
                self.line(s);
            }
            ItemBody::Web {
                action, query, url, ..
            } => {
                let what = url.clone().or(query.clone()).unwrap_or_default();
                let s = self.paint(
                    CYAN,
                    &format!("{indent}web {action:?} {what}").to_lowercase(),
                );
                self.line(s);
            }
            ItemBody::Plan { entries } => {
                self.line(format!("{indent}plan"));
                for e in entries {
                    let mark = match e.status {
                        PlanStatus::Completed => "[x]",
                        PlanStatus::InProgress => "[~]",
                        PlanStatus::Pending => "[ ]",
                    };
                    self.line(format!("{indent}  {mark} {}", e.text));
                }
            }
            ItemBody::Subagent {
                description,
                agent_type,
                ..
            } => {
                self.line(format!(
                    "{indent}subagent {} {}",
                    agent_type.as_deref().unwrap_or(""),
                    description.as_deref().unwrap_or("")
                ));
            }
            ItemBody::Request(r) if r.state == RequestState::Pending => self.request(r),
            _ => {}
        }
    }

    pub fn request(&mut self, r: &Request) {
        match &r.ask {
            Ask::Approval(a) => {
                let s = self.paint(
                    YELLOW,
                    &format!("  ? needs you: {} [{}]", a.title, r.request_id),
                );
                self.line(s);
                if let Some(d) = a.detail.as_ref().filter(|d| !a.title.contains(d.as_str())) {
                    self.line(format!("    {d}"));
                }
                if a.tool_name == "Write"
                    && let Some(c) = a.input.get("content").and_then(|c| c.as_str())
                {
                    for l in c.lines().take(8) {
                        let s = self.paint(GREEN, &format!("    +{l}"));
                        self.line(s);
                    }
                }
                if let (Some(old), Some(new)) = (
                    a.input.get("old_string").and_then(|c| c.as_str()),
                    a.input.get("new_string").and_then(|c| c.as_str()),
                ) {
                    for l in old.lines().take(8) {
                        let s = self.paint(RED, &format!("    -{l}"));
                        self.line(s);
                    }
                    for l in new.lines().take(8) {
                        let s = self.paint(GREEN, &format!("    +{l}"));
                        self.line(s);
                    }
                }
                if let Some(cmd) = a.input.get("command").and_then(|c| c.as_str())
                    && cmd.contains('\n')
                {
                    for l in cmd.lines().take(8) {
                        self.line(format!("    {l}"));
                    }
                }
                self.line("    [a] allow  [s] allow for session  [d] deny  [x] deny and stop");
            }
            Ask::Question(q) => {
                let s = self.paint(YELLOW, &format!("  ? question [{}]", r.request_id));
                self.line(s);
                for qp in &q.questions {
                    self.line(format!("    {}", qp.question));
                    for (i, o) in qp.options.iter().enumerate() {
                        self.line(format!(
                            "      {}. {}{}",
                            i + 1,
                            o.label,
                            o.description
                                .as_ref()
                                .map(|d| format!(" - {d}"))
                                .unwrap_or_default()
                        ));
                    }
                }
                self.line("    answer with a number or text, [d] to decline");
            }
        }
    }

    fn item_completed(&mut self, item: &Item) {
        let indent = if item.parent.is_some() { "    " } else { "  " };
        match &item.body {
            ItemBody::Message { text } => {
                self.messages.remove(&item.id);
                if self.streamed.remove(&item.id) {
                    self.break_line();
                } else if !text.is_empty() {
                    self.line(format!(
                        "{indent}{}",
                        text.replace('\n', &format!("\n{indent}"))
                    ));
                }
            }
            ItemBody::Command {
                output, exit_code, ..
            } => {
                let lines: Vec<&str> = output.lines().collect();
                for l in lines.iter().take(8) {
                    let s = self.paint(DIM, &format!("{indent}│ {l}"));
                    self.line(s);
                }
                if lines.len() > 8 {
                    let s = self.paint(DIM, &format!("{indent}│ … {} more lines", lines.len() - 8));
                    self.line(s);
                }
                self.status_line(indent, item.status, exit_code.map(|c| format!("exit {c}")));
            }
            ItemBody::FileChange { changes } => {
                for c in changes {
                    if let Some(d) = &c.diff {
                        for l in d.lines().take(20) {
                            let style = if l.starts_with('+') {
                                GREEN
                            } else if l.starts_with('-') {
                                RED
                            } else {
                                DIM
                            };
                            let s = self.paint(style, &format!("{indent}  {l}"));
                            self.line(s);
                        }
                    }
                }
                self.status_line(indent, item.status, None);
            }
            ItemBody::Tool { .. } | ItemBody::Web { .. } | ItemBody::Subagent { .. } => {
                if item.status != ItemStatus::Completed {
                    self.status_line(indent, item.status, None);
                }
            }
            ItemBody::Request(r) => {
                let s = match (r.state, &r.decision) {
                    (RequestState::Answered, Some(d)) => format!(
                        "    {} (by {})",
                        decision_words(d),
                        r.answered_by.as_deref().unwrap_or("?")
                    ),
                    (RequestState::Cancelled, _) => "    request withdrawn".into(),
                    _ => return,
                };
                let s = self.paint(DIM, &s);
                self.line(s);
            }
            ItemBody::RateLimit(rl) => {
                let w: Vec<String> = rl
                    .windows
                    .iter()
                    .map(|w| {
                        format!(
                            "{} {}{}",
                            w.window,
                            w.used_percent
                                .map(|p| format!("{p}%"))
                                .unwrap_or_else(|| format!("{:?}", w.status).to_lowercase()),
                            w.reset_at
                                .as_ref()
                                .map(|r| format!(" (resets {r})"))
                                .unwrap_or_default()
                        )
                    })
                    .collect();
                let s = self.paint(DIM, &format!("  limits: {}", w.join(", ")));
                self.line(s);
            }
            ItemBody::Usage(u) => self.last_usage = Some(u.clone()),
            _ => {}
        }
    }

    fn status_line(&mut self, indent: &str, status: ItemStatus, extra: Option<String>) {
        let (style, word) = match status {
            ItemStatus::Completed => (DIM, "done"),
            ItemStatus::Failed => (RED, "failed"),
            ItemStatus::Declined => (YELLOW, "declined"),
            ItemStatus::Cancelled => (YELLOW, "cancelled"),
            ItemStatus::InProgress => return,
        };
        let s = match extra {
            Some(x) => format!("{indent}{word} ({x})"),
            None => format!("{indent}{word}"),
        };
        let s = self.paint(style, &s);
        self.line(s);
    }
}

pub fn decision_words(d: &Decision) -> &'static str {
    match d {
        Decision::Allow => "allowed",
        Decision::AllowForSession { .. } => "allowed for the session",
        Decision::Deny { .. } => "denied",
        Decision::DenyAndStop { .. } => "denied and stopped",
        Decision::Answer { .. } => "answered",
    }
}

fn kind(k: FileChangeKind) -> &'static str {
    match k {
        FileChangeKind::Add => "add",
        FileChangeKind::Update => "update",
        FileChangeKind::Delete => "delete",
    }
}

fn first_line(s: &str) -> &str {
    s.lines().next().unwrap_or_default()
}

fn short(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_owned()
    } else {
        format!("{}…", s.chars().take(max).collect::<String>())
    }
}
