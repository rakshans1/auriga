//! `auriga`: run, watch and answer coding-agent sessions from a terminal. Talks to `aurigad`
//! over its socket, starting it in the background when it is not running.

mod render;

use anyhow::{Context, Result, anyhow, bail};
use auriga_daemon::client::{Client, ClientError};
use auriga_daemon::{ServeOptions, default_socket, home_dir};
use auriga_protocol::rpc::*;
use auriga_protocol::*;
use clap::{Parser, Subcommand};
use render::Renderer;
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead, IsTerminal};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(
    name = "auriga",
    version,
    about = "Drive your coding-agent CLIs as headless sessions"
)]
struct Cli {
    /// aurigad socket [default: $AURIGA_SOCKET or ~/.auriga/aurigad.sock]
    #[arg(long, global = true)]
    socket: Option<PathBuf>,
    /// Print JSON (results, or one event per line) instead of text.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Installed providers.
    Providers,
    /// Signed in? Plan and limits. Spends no model tokens.
    Probe {
        provider: String,
        #[arg(long)]
        account: Option<String>,
    },
    /// Start a session and its first turn; stream events and answer approvals here.
    Run {
        provider: String,
        prompt: String,
        #[arg(long)]
        cwd: Option<PathBuf>,
        /// ask | auto_edits | auto | full
        #[arg(long, default_value = "ask")]
        policy: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        effort: Option<String>,
        #[arg(long)]
        account: Option<String>,
        /// Extra directory the agent may edit (repeatable).
        #[arg(long = "allow-dir")]
        allow_dirs: Vec<String>,
        /// key=value (repeatable).
        #[arg(long = "label")]
        labels: Vec<String>,
        /// Print the session id and return; the session keeps running in aurigad.
        #[arg(long)]
        detach: bool,
    },
    /// Start another turn in a session.
    Send {
        session: String,
        prompt: String,
        #[arg(long)]
        detach: bool,
    },
    /// Sessions, newest first.
    Ls {
        #[arg(long = "state")]
        states: Vec<String>,
        #[arg(long = "label")]
        labels: Vec<String>,
        #[arg(long)]
        provider: Option<String>,
        #[arg(long, default_value_t = 30)]
        limit: u32,
    },
    /// One session and its pending requests.
    Show { session: String },
    /// Replay a session's events, then follow it live and answer its requests.
    Attach {
        session: String,
        /// Replay events after this global cursor [default: from the start].
        #[arg(long)]
        after: Option<u64>,
        /// Exit after the replay instead of following.
        #[arg(long)]
        no_follow: bool,
    },
    /// Allow a pending request.
    Approve {
        request: String,
        /// Remember for the rest of the session.
        #[arg(long)]
        session: bool,
        /// With --session: the rule to remember, e.g. 'Bash(npm test:*)'.
        #[arg(long)]
        rule: Option<String>,
    },
    /// Deny a pending request.
    Deny {
        request: String,
        #[arg(long)]
        message: Option<String>,
        /// Also stop the turn.
        #[arg(long)]
        stop: bool,
    },
    /// Answer a pending question.
    Answer {
        request: String,
        answer: String,
        /// The question text (defaults to the request's first question).
        #[arg(long)]
        question: Option<String>,
    },
    /// Interrupt the running turn.
    Stop { session: String },
    /// Interrupt, stop the process and end the session.
    Close { session: String },
    /// Interrupt every running turn and stop every process.
    StopAll,
    /// Last-known usage windows.
    Usage {
        provider: String,
        #[arg(long)]
        account: Option<String>,
    },
    /// Daemon status.
    Status,
    /// Print the protocol's JSON Schema.
    Schema,
    /// Run the daemon in the foreground.
    Serve {
        #[arg(long)]
        stdio: bool,
        #[arg(long)]
        no_socket: bool,
        #[arg(long)]
        data_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 300)]
        idle_timeout: u64,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("auriga: {e:#}");
            ExitCode::from(1)
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode> {
    let socket = cli.socket.clone().unwrap_or_else(default_socket);
    let json = cli.json;
    match cli.cmd {
        Cmd::Schema => {
            println!(
                "{}",
                serde_json::to_string_pretty(&auriga_protocol::schema::protocol_schema())?
            );
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Serve {
            stdio,
            no_socket,
            data_dir,
            idle_timeout,
        } => {
            auriga_daemon::serve(ServeOptions {
                socket: (!no_socket).then_some(socket),
                stdio,
                data_dir: data_dir.unwrap_or_else(home_dir),
                consumer: "auriga".into(),
                idle_timeout: Duration::from_secs(idle_timeout),
            })
            .await?;
            Ok(ExitCode::SUCCESS)
        }
        cmd => {
            let mut client = connect(&socket).await?;
            command(&mut client, cmd, json).await
        }
    }
}

async fn command(c: &mut Client, cmd: Cmd, json: bool) -> Result<ExitCode> {
    match cmd {
        Cmd::Providers => {
            let r: ProvidersListResult = c.call("providers.list", json!(null)).await?;
            print_or(json, &r, || {
                for p in &r.providers {
                    println!(
                        "{:<8} {:<10} {}",
                        p.id,
                        if p.installed {
                            p.version.clone().unwrap_or_default()
                        } else {
                            "not installed".into()
                        },
                        p.path.clone().unwrap_or_default()
                    );
                }
            })
        }
        Cmd::Probe { provider, account } => {
            let p: Probe = c
                .call(
                    "providers.probe",
                    ProbeParams {
                        provider: provider_id(&provider),
                        account: account.map(Into::into),
                    },
                )
                .await?;
            print_or(json, &p, || {
                println!(
                    "{} ({}) {}",
                    p.provider,
                    p.account,
                    if p.signed_in {
                        "signed in"
                    } else {
                        "not signed in"
                    }
                );
                if let Some(v) = &p.version {
                    println!("  version   {v}");
                }
                if let Some(plan) = &p.plan {
                    println!("  plan      {plan}");
                }
                if let Some(e) = &p.email {
                    println!("  account   {e}");
                }
                println!(
                    "  api key   {}",
                    p.api_key_source.as_deref().unwrap_or("none")
                );
                if !p.models.is_empty() {
                    println!("  models    {}", p.models.join(", "));
                }
                if let Some(l) = &p.limits {
                    for w in &l.windows {
                        println!(
                            "  limit     {} {}{}",
                            w.window,
                            w.used_percent.map(|u| format!("{u}%")).unwrap_or_default(),
                            w.reset_at
                                .as_ref()
                                .map(|r| format!(" resets {r}"))
                                .unwrap_or_default()
                        );
                    }
                }
                if let Some(f) = &p.failure {
                    println!("  problem   {}: {}", f.class, f.message);
                }
            })
        }
        Cmd::Run {
            provider,
            prompt,
            cwd,
            policy,
            model,
            effort,
            account,
            allow_dirs,
            labels,
            detach,
        } => {
            let cwd = match cwd {
                Some(d) => d,
                None => std::env::current_dir()?,
            };
            std::fs::create_dir_all(&cwd).ok();
            let cwd = cwd
                .canonicalize()
                .with_context(|| format!("cwd {}", cwd.display()))?;
            let mode = PolicyMode::parse(&policy)
                .ok_or_else(|| anyhow!("unknown policy {policy}: ask, auto_edits, auto, full"))?;
            let mut labels = parse_labels(&labels)?;
            labels
                .entry("consumer".into())
                .or_insert_with(|| "auriga-cli".into());
            let created: SessionCreateResult = c
                .call(
                    "session.create",
                    SessionCreateParams {
                        resume: None,
                        source_policy: None,
                        strict_resume: false,
                        home: None,
                        provider: provider_id(&provider),
                        account: account.map(Into::into),
                        cwd: cwd.display().to_string(),
                        model,
                        effort,
                        policy: Policy {
                            mode,
                            allow_dirs,
                            ..Policy::default()
                        },
                        labels,
                        env: Default::default(),
                        input: None,
                    },
                )
                .await?;
            start_and_follow(c, created.session.id, prompt, detach, json, Some(0)).await
        }
        Cmd::Send {
            session,
            prompt,
            detach,
        } => {
            let id = resolve(c, &session).await?;
            start_and_follow(c, id, prompt, detach, json, None).await
        }
        Cmd::Ls {
            states,
            labels,
            provider,
            limit,
        } => {
            let states = states
                .iter()
                .map(|s| SessionState::parse(s).ok_or_else(|| anyhow!("unknown state {s}")))
                .collect::<Result<Vec<_>>>()?;
            let r: SessionListResult = c
                .call(
                    "session.list",
                    SessionListParams {
                        provider: provider.as_deref().map(provider_id),
                        states,
                        labels: parse_labels(&labels)?,
                        limit: Some(limit),
                    },
                )
                .await?;
            print_or(json, &r, || {
                if r.sessions.is_empty() {
                    println!("no sessions");
                }
                for s in &r.sessions {
                    println!(
                        "{}  {:<7} {:<9} {:<4} turns {:<3} {}{}  {}",
                        s.id,
                        s.provider,
                        s.state.as_str(),
                        if s.live { "live" } else { "" },
                        s.turns,
                        if s.pending_requests > 0 {
                            format!("needs you ({}) ", s.pending_requests)
                        } else {
                            String::new()
                        },
                        s.title.as_deref().unwrap_or("-"),
                        s.cwd
                    );
                }
            })
        }
        Cmd::Show { session } => {
            let id = resolve(c, &session).await?;
            let d: SessionDetail = c.call("session.get", SessionRef { session: id }).await?;
            print_or(json, &d, || {
                println!("{}", serde_json::to_string_pretty(&d).unwrap_or_default());
            })
        }
        Cmd::Attach {
            session,
            after,
            no_follow,
        } => {
            let id = resolve(c, &session).await?;
            let d: SessionDetail = c
                .call(
                    "session.get",
                    SessionRef {
                        session: id.clone(),
                    },
                )
                .await?;
            let mut events = c.take_events();
            let _: SubscribeResult = c
                .call(
                    "events.subscribe",
                    SubscribeParams {
                        filter: EventFilter {
                            sessions: vec![id.clone()],
                            types: vec![],
                        },
                        after_cursor: Some(after.unwrap_or(0)),
                    },
                )
                .await?;
            let stop = if no_follow {
                Stop::AtCursor(d.session.last_cursor)
            } else {
                Stop::Never
            };
            follow(c, &mut events, &id, stop, json).await
        }
        Cmd::Approve {
            request,
            session,
            rule,
        } => {
            let decision = if session {
                Decision::AllowForSession { rule }
            } else {
                Decision::Allow
            };
            respond(c, request, decision, json).await
        }
        Cmd::Deny {
            request,
            message,
            stop,
        } => {
            let decision = if stop {
                Decision::DenyAndStop { message }
            } else {
                Decision::Deny { message }
            };
            respond(c, request, decision, json).await
        }
        Cmd::Answer {
            request,
            answer,
            question,
        } => {
            let question = match question {
                Some(q) => q,
                None => first_question(c, &request).await?,
            };
            respond(
                c,
                request,
                Decision::Answer {
                    answers: BTreeMap::from([(question, answer)]),
                },
                json,
            )
            .await
        }
        Cmd::Stop { session } => {
            let id = resolve(c, &session).await?;
            let r: InterruptResult = c.call("turn.interrupt", SessionRef { session: id }).await?;
            print_or(json, &r, || {
                println!(
                    "{}",
                    if r.interrupted {
                        "interrupted"
                    } else {
                        "nothing was running"
                    }
                )
            })
        }
        Cmd::Close { session } => {
            let id = resolve(c, &session).await?;
            let r: SessionInfo = c.call("session.close", SessionRef { session: id }).await?;
            print_or(json, &r, || println!("{} {}", r.id, r.state.as_str()))
        }
        Cmd::StopAll => {
            let r: StopAllResult = c.call("stop_all", json!(null)).await?;
            print_or(json, &r, || {
                println!("stopped {} session(s)", r.stopped.len())
            })
        }
        Cmd::Usage { provider, account } => {
            let r: UsageResult = c
                .call(
                    "usage.get",
                    UsageParams {
                        provider: provider_id(&provider),
                        account: account.map(Into::into),
                    },
                )
                .await?;
            print_or(json, &r, || match &r.limits {
                None => println!("no limits reported yet (they arrive with the first turn)"),
                Some(l) => {
                    for w in &l.windows {
                        println!(
                            "{:<12} {:>6}  {}",
                            w.window,
                            w.used_percent
                                .map(|u| format!("{u}%"))
                                .unwrap_or_else(|| format!("{:?}", w.status).to_lowercase()),
                            w.reset_at
                                .as_deref()
                                .map(|r| format!("resets {r}"))
                                .unwrap_or_default()
                        );
                    }
                    println!("reported {}", r.reported_at.as_deref().unwrap_or("?"));
                }
            })
        }
        Cmd::Status => {
            let s: DaemonStatus = c.call("daemon.status", json!(null)).await?;
            print_or(json, &s, || {
                println!(
                    "aurigad {} (protocol {}) pid {} since {}\n  socket {}\n  data   {}\n  live sessions {} · clients {} · cursor {}",
                    s.version,
                    s.protocol,
                    s.pid,
                    s.started_at,
                    s.socket.as_deref().unwrap_or("-"),
                    s.data_dir,
                    s.live_sessions,
                    s.clients,
                    s.cursor
                )
            })
        }
        Cmd::Schema | Cmd::Serve { .. } => unreachable!(),
    }
}

fn print_or<T: serde::Serialize>(json: bool, v: &T, text: impl FnOnce()) -> Result<ExitCode> {
    if json {
        println!("{}", serde_json::to_string(v)?);
    } else {
        text();
    }
    Ok(ExitCode::SUCCESS)
}

/// `agy`, `grok`, `opencode` and `gemini` are short for their ACP providers (`acp:agy`, …).
fn provider_id(name: &str) -> ProviderId {
    match name {
        "agy" | "grok" | "opencode" | "gemini" => format!("acp:{name}").into(),
        other => other.into(),
    }
}

fn parse_labels(labels: &[String]) -> Result<BTreeMap<String, String>> {
    labels
        .iter()
        .map(|l| {
            l.split_once('=')
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .ok_or_else(|| anyhow!("label must be key=value: {l}"))
        })
        .collect()
}

/// Accept a full session id or a unique prefix.
async fn resolve(c: &Client, s: &str) -> Result<SessionId> {
    let r: SessionListResult = c
        .call(
            "session.list",
            SessionListParams {
                limit: Some(5000),
                ..Default::default()
            },
        )
        .await?;
    let hits: Vec<&SessionInfo> = r
        .sessions
        .iter()
        .filter(|x| x.id.as_str().starts_with(s))
        .collect();
    match hits.as_slice() {
        [one] => Ok(one.id.clone()),
        [] => bail!("no session {s}"),
        _ => bail!("{s} matches {} sessions", hits.len()),
    }
}

async fn first_question(c: &Client, request: &str) -> Result<String> {
    let r: SessionListResult = c
        .call(
            "session.list",
            SessionListParams {
                limit: Some(5000),
                ..Default::default()
            },
        )
        .await?;
    for s in r.sessions.iter().filter(|s| s.pending_requests > 0) {
        let d: SessionDetail = c
            .call(
                "session.get",
                SessionRef {
                    session: s.id.clone(),
                },
            )
            .await?;
        for p in d.pending {
            if p.request_id.as_str() == request
                && let Ask::Question(q) = p.ask
            {
                return q
                    .questions
                    .first()
                    .map(|q| q.question.clone())
                    .ok_or_else(|| anyhow!("the request has no question"));
            }
        }
    }
    bail!("no pending question {request}")
}

async fn respond(c: &Client, request: String, decision: Decision, json: bool) -> Result<ExitCode> {
    let r: RespondResult = c
        .call(
            "request.respond",
            RespondParams {
                request_id: request.into(),
                decision,
                by: Some("auriga-cli".into()),
            },
        )
        .await
        .map_err(explain)?;
    print_or(json, &r, || {
        println!(
            "{} {}",
            r.request.request_id,
            r.request
                .decision
                .as_ref()
                .map(render::decision_words)
                .unwrap_or("")
        )
    })
}

fn explain(e: ClientError) -> anyhow::Error {
    match e {
        ClientError::Rpc(r) => anyhow!("{} [{}]", r.message, r.reason().unwrap_or("error")),
        other => anyhow!(other),
    }
}

async fn start_and_follow(
    c: &mut Client,
    id: SessionId,
    prompt: String,
    detach: bool,
    json: bool,
    after: Option<u64>,
) -> Result<ExitCode> {
    let mut events = c.take_events();
    let sub: SubscribeResult = c
        .call(
            "events.subscribe",
            SubscribeParams {
                filter: EventFilter {
                    sessions: vec![id.clone()],
                    types: vec![],
                },
                after_cursor: after,
            },
        )
        .await?;
    let _ = sub;
    let t: TurnStartResult = c
        .call(
            "turn.start",
            TurnStartParams {
                session: id.clone(),
                input: Input::text(prompt),
            },
        )
        .await
        .map_err(explain)?;
    if detach {
        let v = json!({ "session": id, "turn": t.turn, "queued": t.queued });
        return print_or(json, &v, || {
            println!(
                "session {id} turn {}{}",
                t.turn,
                if t.queued { " (queued)" } else { "" }
            );
            println!(
                "  follow:  auriga attach {id}\n  answer:  auriga approve <request> / auriga deny <request>"
            );
        });
    }
    follow(c, &mut events, &id, Stop::AfterTurn(t.turn), json).await
}

enum Stop {
    AfterTurn(TurnId),
    AtCursor(u64),
    Never,
}

/// Render events; answer requests from stdin; Ctrl-C interrupts the turn, twice detaches.
async fn follow(
    c: &Client,
    events: &mut mpsc::UnboundedReceiver<EventNotification>,
    session: &SessionId,
    stop: Stop,
    json: bool,
) -> Result<ExitCode> {
    let mut r = Renderer::new();
    let interactive = !json;
    let mut answers = if interactive {
        Some(stdin_lines())
    } else {
        None
    };
    let mut queue: VecDeque<Request> = VecDeque::new();
    // Answers typed (or piped) before the request they answer arrives wait here.
    let mut typed: VecDeque<String> = VecDeque::new();
    let mut prompted: Option<RequestId> = None;
    let mut last_rendered: Option<RequestId> = None;
    let mut interrupts = 0u32;
    if let Stop::AtCursor(0) = stop {
        return Ok(ExitCode::SUCCESS);
    }
    loop {
        tokio::select! {
            n = events.recv() => {
                let Some(n) = n else { bail!("aurigad closed the connection") };
                let e = n.event;
                if json {
                    println!("{}", serde_json::to_string(&e)?);
                } else {
                    r.event(&e);
                }
                match &e.body {
                    EventBody::ItemStarted { item: Item { body: ItemBody::Request(req), .. } }
                        if req.state == RequestState::Pending =>
                    {
                        queue.push_back((**req).clone());
                        last_rendered = Some(req.request_id.clone());
                    }
                    EventBody::ItemCompleted { item: Item { body: ItemBody::Request(req), .. } } => {
                        queue.retain(|q| q.request_id != req.request_id);
                    }
                    EventBody::TurnTerminal { status, .. } => {
                        if let Stop::AfterTurn(t) = &stop
                            && e.turn.as_ref() == Some(t)
                        {
                            return Ok(match status {
                                TurnStatus::Completed => ExitCode::SUCCESS,
                                TurnStatus::Interrupted => ExitCode::from(130),
                                TurnStatus::Failed => ExitCode::from(2),
                            });
                        }
                    }
                    _ => {}
                }
                if let Stop::AtCursor(end) = stop
                    && e.cursor >= end
                {
                    return Ok(ExitCode::SUCCESS);
                }
            }
            line = async {
                match answers.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match line {
                    Some(l) if !l.trim().is_empty() => typed.push_back(l),
                    Some(_) => {}
                    None => answers = None,
                }
            }
            _ = tokio::signal::ctrl_c() => {
                interrupts += 1;
                if interrupts > 1 || matches!(stop, Stop::Never | Stop::AtCursor(_)) {
                    eprintln!("\ndetached; the session continues in aurigad (auriga attach {session})");
                    return Ok(ExitCode::from(130));
                }
                eprintln!("\ninterrupting… (Ctrl-C again to detach)");
                let _: Result<InterruptResult, _> =
                    c.call("turn.interrupt", SessionRef { session: session.clone() }).await;
            }
        }
        if !interactive {
            continue;
        }
        // Answer the front request with the next typed line.
        while let Some(req) = queue.front().cloned() {
            let Some(line) = typed.pop_front() else { break };
            let Some(decision) = parse_answer(&req, line.trim()) else {
                eprintln!("  answer a, s, d [message] or x");
                prompted = None;
                continue;
            };
            let res: Result<RespondResult, _> = c
                .call(
                    "request.respond",
                    RespondParams {
                        request_id: req.request_id.clone(),
                        decision,
                        by: Some("auriga-cli".into()),
                    },
                )
                .await;
            if let Err(e) = res {
                eprintln!("  {}", explain(e));
            }
            queue.pop_front();
        }
        if let Some(front) = queue.front()
            && answers.is_some()
            && prompted.as_ref() != Some(&front.request_id)
        {
            if last_rendered.as_ref() != Some(&front.request_id) {
                r.request(front);
                last_rendered = Some(front.request_id.clone());
            }
            prompt();
            prompted = Some(front.request_id.clone());
        }
    }
}

fn prompt() {
    use std::io::Write;
    print!("  > ");
    let _ = std::io::stdout().flush();
}

fn parse_answer(req: &Request, line: &str) -> Option<Decision> {
    let (head, rest) = line
        .split_once(' ')
        .map(|(h, r)| (h, r.trim()))
        .unwrap_or((line, ""));
    let message = (!rest.is_empty()).then(|| rest.to_owned());
    match &req.ask {
        Ask::Approval(_) => match head.to_lowercase().as_str() {
            "a" | "y" | "yes" | "allow" => Some(Decision::Allow),
            "s" | "session" => Some(Decision::AllowForSession { rule: None }),
            "d" | "n" | "no" | "deny" => Some(Decision::Deny { message }),
            "x" | "stop" => Some(Decision::DenyAndStop { message }),
            _ => None,
        },
        Ask::Question(q) => {
            if matches!(head, "d" | "decline") && rest.is_empty() {
                return Some(Decision::Deny { message: None });
            }
            let qp = q.questions.first()?;
            let answer = match line.parse::<usize>() {
                Ok(n) if n >= 1 && n <= qp.options.len() => qp.options[n - 1].label.clone(),
                _ if !line.is_empty() => line.to_owned(),
                _ => return None,
            };
            Some(Decision::Answer {
                answers: BTreeMap::from([(qp.question.clone(), answer)]),
            })
        }
    }
}

/// Lines from stdin on a blocking thread.
fn stdin_lines() -> mpsc::UnboundedReceiver<String> {
    let (tx, rx) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    rx
}

/// Connect to aurigad, starting it in the background if nothing is listening.
async fn connect(socket: &Path) -> Result<Client> {
    if let Ok(c) = Client::connect(socket).await {
        return Ok(c);
    }
    spawn_daemon(socket)?;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match Client::connect(socket).await {
            Ok(c) => return Ok(c),
            Err(_) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            Err(e) => {
                let log = home_dir().join("aurigad.log");
                bail!(
                    "could not start aurigad on {} ({e}); see {}",
                    socket.display(),
                    log.display()
                )
            }
        }
    }
}

fn spawn_daemon(socket: &Path) -> Result<()> {
    use std::os::unix::process::CommandExt;
    let exe = std::env::current_exe()?;
    let sibling = exe.with_file_name("aurigad");
    let bin = if sibling.exists() {
        sibling
    } else {
        PathBuf::from("aurigad")
    };
    let home = home_dir();
    std::fs::create_dir_all(&home)?;
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(home.join("aurigad.log"))?;
    let mut cmd = std::process::Command::new(&bin);
    cmd.arg("--socket")
        .arg(socket)
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        // Its own process group: Ctrl-C in this terminal does not reach it.
        .process_group(0);
    cmd.spawn()
        .with_context(|| format!("starting {}", bin.display()))?;
    if std::io::stderr().is_terminal() {
        eprintln!("started aurigad ({})", socket.display());
    }
    Ok(())
}
