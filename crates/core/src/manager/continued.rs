//! Sessions that continue a native conversation auriga did not create, such as one from the
//! provider's own terminal UI. The history belongs to that conversation, so these sessions keep
//! its native id or fail: they never fall back to a fresh one.
use super::*;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

fn valid_native_id(id: &str) -> bool {
    // The id becomes a CLI argument. It must never read as a flag.
    (1..=128).contains(&id.len())
        && id.starts_with(|c: char| c.is_ascii_alphanumeric())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// How long another process that has the session open may take to end: one of a daemon that died
/// finishes its turn first.
const OWNER_GRACE: Duration = Duration::from_secs(5);

/// How far into its arguments a CLI's own name is looked for.
const OWNER_NAME_WORDS: usize = 8;

/// How many words `ps` writes a start time with, such as `Mon Jan  5 09:00:00 2026`.
const START_WORDS: usize = 5;

/// What a CLI process says about itself in `<config dir>/sessions/<pid>.json`. Its arguments keep
/// naming the session it was started on, this names the one it has open now.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Note {
    #[serde(default)]
    session_id: String,
    /// The start of the process as `ps` writes it, in UTC. Tells it from a later one with its pid.
    #[serde(default)]
    proc_start: String,
}

/// `Ok(None)`: it wrote none. An error is not that: the CLI rewrites the file in place, so a read
/// can find half of it.
fn read_note(config: Option<&Path>, pid: u32) -> std::io::Result<Option<Note>> {
    let Some(config) = config else {
        return Ok(None);
    };
    match std::fs::read(config.join("sessions").join(format!("{pid}.json"))) {
        Ok(text) => Ok(Some(serde_json::from_slice(&text)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// The pid of a process, in `ps -o pid=,lstart=,args=` lines, that has this native session open.
/// One whose note cannot be read counts: it may.
fn owner_in(
    processes: &str,
    native: &str,
    note: impl Fn(u32) -> std::io::Result<Option<Note>>,
) -> Option<u32> {
    processes.lines().find_map(|line| {
        let mut words = line.split_whitespace();
        let pid = words.next()?.parse().ok()?;
        let started: Vec<&str> = words.by_ref().take(START_WORDS).collect();
        let words: Vec<&str> = words.collect();
        // The CLI itself, or a runtime or shell that runs it. Not a tool that was given the same words, such as grep.
        // A path may hold spaces, so any of the first words counts: too many is safe here, too few is not.
        // The program file may be named after its version, in a folder with the CLI's name.
        let runs_it = |w: &&str| {
            let path = w.to_ascii_lowercase();
            let name = path.rsplit('/').next().unwrap_or(&path);
            path.contains("claude") || ["node", "bun", "cli.js"].contains(&name)
        };
        if !words.iter().take(OWNER_NAME_WORDS).any(runs_it) {
            return None;
        }
        let Ok(note) = note(pid) else {
            return Some(pid);
        };
        if let Some(note) = note {
            if note.session_id.eq_ignore_ascii_case(native) {
                return Some(pid);
            }
            // It left the session it was started on. Only its own note can say so.
            if note.proc_start.split_whitespace().eq(started) {
                return None;
            }
        }
        // A fork only reads the session and writes its own.
        if words.contains(&"--fork-session") {
            return None;
        }
        let flags = ["--resume", "-r", "--session-id"];
        let named = words
            .windows(2)
            .any(|w| flags.contains(&w[0]) && w[1].eq_ignore_ascii_case(native))
            || words.iter().any(|w| {
                w.split_once('=')
                    .is_some_and(|(f, id)| flags.contains(&f) && id.eq_ignore_ascii_case(native))
            });
        named.then_some(pid)
    })
}

/// Two processes on one native session damage its history. Proves that none has it: the caller
/// may have missed one, and the process of a daemon that died can outlive it. `config` is where
/// the CLI keeps its files.
async fn no_other_owner(native: &str, config: Option<PathBuf>) -> std::result::Result<(), Failure> {
    let deadline = tokio::time::Instant::now() + OWNER_GRACE;
    loop {
        let (native, config) = (native.to_owned(), config.clone());
        // Not tokio's process: that needs SIGCHLD, which a daemon started with blocked signals never gets.
        let owner = tokio::task::spawn_blocking(move || {
            let listed = std::process::Command::new("/bin/ps")
                .args(["-axww", "-o", "pid=,lstart=,args="])
                .env("LC_ALL", "C")
                .env("TZ", "UTC")
                .stdin(std::process::Stdio::null())
                .output()
                .ok()
                .filter(|o| o.status.success())?;
            let listed = String::from_utf8_lossy(&listed.stdout);
            Some(owner_in(&listed, &native, |pid| {
                read_note(config.as_deref(), pid)
            }))
        })
        .await;
        let why = match owner {
            Ok(Some(None)) => return Ok(()),
            Ok(Some(Some(pid))) => format!("process {pid} still has this session open"),
            _ => "the running processes could not be listed".into(),
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(Failure::new(FailureClass::ProviderError, why));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// A clear the CLI has not answered yet.
pub(super) struct Clearing {
    /// Labels of the session that takes the process over.
    labels: BTreeMap<String, String>,
    /// The new session, or why the CLI stayed in its conversation. Dropped when the process ends.
    pub(super) done: oneshot::Sender<std::result::Result<Moved, String>>,
    /// The last permission mode Claude reported since it was asked.
    pub(super) reported: Option<ClaudePermissionMode>,
}

/// The new session, and what still runs to bring Claude back to the mode from before.
type Moved = (SessionId, Option<JoinHandle<()>>);

impl SessionManager {
    pub(super) async fn continue_session(
        &self,
        mut p: SessionCreateParams,
    ) -> Result<SessionCreateResult> {
        let inner = &self.inner;
        let native = p.resume.take().unwrap_or_default();
        if !valid_native_id(&native) {
            return Err(CoreError::InvalidParams("invalid resume id".into()));
        }
        if p.strict_resume || p.source_policy.is_some() || p.home.is_some() {
            return Err(CoreError::InvalidParams(
                "use session.import for a strict session".into(),
            ));
        }
        let input = p.input.take();
        let driver = inner.driver(&p.provider)?;
        if !driver.continues_sessions() {
            return Err(CoreError::InvalidParams(format!(
                "{} cannot continue an existing session",
                p.provider
            )));
        }
        let mut info = self.new_session(p)?;
        info.native_id = Some(native.clone());
        info.continued = true;
        let input = match input {
            Some(input) => Some(inner.prepare_input(&info, input).await?),
            None => None,
        };
        // Before the lock, which is one for all sessions.
        let (spec, missing) = inner.start_spec(&info).await?;
        {
            let _one = inner.continuing.lock().await;
            if let Some(open) = inner.store().open_native(&info.provider, &native)? {
                return Err(CoreError::InvalidState(format!(
                    "{native} is already open as {open}"
                )));
            }
            no_other_owner(&native, inner.claude_home(&info)).await?;
            // Prove the resume before anything is recorded. A failure leaves no session behind.
            inner.make_room(&info.id).await;
            let opened = driver.open(spec).await.map_err(CoreError::Failure)?;
            let stored = inner.store().insert_session(&info);
            if let Err(e) = stored {
                let _ = opened.live.close().await;
                return Err(e.into());
            }
            inner.emit(
                &info.id,
                None,
                EventBody::SessionCreated {
                    info: Box::new(info.clone()),
                },
            );
            let sess = inner.sess(&info.id)?;
            let mut live = sess.live.lock().await;
            inner.install(&sess, &mut live, opened);
            inner.say_missing(&sess, None, &missing);
        }
        let turn = match input {
            Some(input) => Some(inner.clone().start_turn(&info.id, input, false).await?.turn),
            None => None,
        };
        Ok(SessionCreateResult {
            session: inner.info(&info.id)?,
            turn,
            missing: missing.iter().map(|m| m.0.to_owned()).collect(),
        })
    }
}

impl Inner {
    /// Where the CLI of this session keeps its files.
    fn claude_home(&self, info: &SessionInfo) -> Option<PathBuf> {
        let spec = self.spec(info).ok()?;
        let dir = spec
            .account
            .dir
            .or_else(|| spec.env.get("CLAUDE_CONFIG_DIR").cloned());
        match dir.filter(|d| !d.is_empty()) {
            Some(dir) => Some(dir.into()),
            None => Some(Path::new(spec.env.get("HOME")?).join(".claude")),
        }
    }

    /// Before a continued session gets a process again.
    pub(super) async fn sole_owner(&self, info: &SessionInfo) -> std::result::Result<(), Failure> {
        match &info.native_id {
            Some(native) if info.continued => no_other_owner(native, self.claude_home(info)).await,
            _ => Ok(()),
        }
    }

    /// Record a turn the CLI began by itself. Its input is empty.
    pub(super) fn adopt_turn(&self, sess: &Arc<Sess>) {
        let turn: TurnId = clock::new_id("turn").into();
        {
            let mut rt = sess.rt();
            if !rt.is_live || rt.current.is_some() {
                return;
            }
            rt.current = Some(turn.clone());
            rt.interrupting = false;
        }
        let input = Input::default();
        let _ = self
            .store()
            .insert_turn(&turn, &sess.id, &input, "running", &clock::now());
        self.emit(&sess.id, Some(&turn), EventBody::TurnStarted { input });
        self.set_state(&sess.id, SessionState::Working, None);
    }

    /// The CLI answered with another native id. Stop it before it writes any further.
    pub(super) async fn lose_continued(self: &Arc<Self>, sess: &Arc<Sess>, other: &str) {
        self.stop_process(sess, None).await;
        let turn = sess.rt().current.clone();
        if let Some(turn) = turn {
            let f = Failure::new(
                FailureClass::ResumeLost,
                format!("the CLI opened another session ({other})"),
            );
            self.finish_turn(sess, &turn, TurnStatus::Failed, Some(f), None);
        }
    }

    /// Ask the CLI for a new conversation and wait until its process has moved to a new session.
    pub(super) async fn clear_continued(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        labels: BTreeMap<String, String>,
    ) -> Result<SessionInfo> {
        // Held to the end: a message that arrives meanwhile finds the session ended, and is refused.
        let _gate = sess.lifecycle.lock().await;
        if self.info(&sess.id)?.state == SessionState::Ended {
            return Err(CoreError::InvalidState(format!(
                "session {} is ended",
                sess.id
            )));
        }
        let at_rest = |rt: &Rt| {
            if rt.current.is_some() || !rt.pending.is_empty() {
                return Err(CoreError::InvalidState(
                    "finish or interrupt the turn before clearing".into(),
                ));
            }
            Ok(())
        };
        at_rest(&sess.rt())?;
        // After a restart of the daemon the session has no process yet.
        self.ensure_live(sess, &clock::new_id("turn").into())
            .await
            .map_err(CoreError::Failure)?;
        let (done, mut answer) = oneshot::channel();
        let asked = {
            let mut live = sess.live.lock().await;
            {
                let mut rt = sess.rt();
                at_rest(&rt)?;
                rt.clearing = Some(Clearing {
                    labels,
                    done,
                    reported: None,
                });
            }
            match live.as_mut() {
                Some(l) => l.clear().await,
                None => Err(Failure::new(
                    FailureClass::Crashed,
                    "the CLI process exited",
                )),
            }
        };
        let why = match asked {
            Err(f) => f.message,
            Ok(()) => {
                let mut waited = tokio::time::timeout(self.cfg.clear_timeout, &mut answer).await;
                // Too late to give up when the process is just being handed over.
                if waited.is_err() && sess.rt().clearing.take().is_none() {
                    waited = Ok(answer.await);
                }
                match waited {
                    Ok(Ok(Ok((new, back)))) => {
                        if let Some(back) = back {
                            let _ = back.await;
                        }
                        if self.sess(&new)?.rt().detach_failed {
                            return Err(CoreError::InvalidState(
                                "cleared, but the CLI process could not be confirmed stopped"
                                    .into(),
                            ));
                        }
                        return self.info(&new);
                    }
                    Ok(Ok(Err(why))) => return Err(CoreError::InvalidState(why)),
                    Ok(Err(_)) => {
                        "the CLI process ended before it opened a new conversation".into()
                    }
                    Err(_) => "the CLI did not open a new conversation in time".to_string(),
                }
            }
        };
        // Which conversation the process has open is unknown now, so it must not go on.
        sess.rt().clearing = None;
        self.detach(sess, None).await?;
        if sess.rt().detach_failed {
            return Err(CoreError::InvalidState(
                "the CLI process could not be confirmed stopped".into(),
            ));
        }
        Err(CoreError::Failure(Failure::new(
            FailureClass::ProviderError,
            why,
        )))
    }

    /// The CLI opened a new conversation because it was asked to. Its process, with the work it
    /// runs in the background, goes to a new session, and `sess` ends. Returns the new owner.
    pub(super) async fn hand_over(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        generation: u64,
        native: &str,
        mode: Option<ClaudePermissionMode>,
    ) -> Option<(Arc<Sess>, u64)> {
        let mut old_live = sess.live.lock().await;
        let clearing = {
            let mut rt = sess.rt();
            // A clear that was given up: the process is being stopped.
            if rt.generation != generation || !rt.is_live {
                return None;
            }
            let clearing = rt.clearing.take()?;
            // Dropping it makes the caller stop the process.
            if rt.current.is_some() || !rt.pending.is_empty() {
                return None;
            }
            clearing
        };
        let now = clock::now();
        let moved = self.info(&sess.id).and_then(|old| {
            let new = SessionInfo {
                id: clock::new_id("ses").into(),
                native_id: Some(native.to_owned()),
                labels: clearing.labels,
                state: SessionState::Idle,
                limited: None,
                title: None,
                created_at: now.clone(),
                updated_at: now,
                turns: 0,
                pending_requests: 0,
                active_turn_id: None,
                background_tasks: 0,
                live: false,
                last_cursor: 0,
                // The model, effort, policy, folder, account and environment stay.
                ..old
            };
            if let Some(open) = self.store().open_native(&new.provider, native)? {
                return Err(CoreError::InvalidState(format!(
                    "{native} is already open as {open}"
                )));
            }
            Ok(new)
        });
        let next = Arc::new(Sess::new(match &moved {
            Ok(new) => new.id.clone(),
            Err(_) => sess.id.clone(),
        }));
        // Held until the process is in it, so nobody who sees the new session starts another one.
        let mut new_live = next.live.lock().await;
        let stored = moved.and_then(|new| {
            self.sessions_map().insert(new.id.clone(), next.clone());
            if let Err(e) = self.store().hand_over(&sess.id, &new) {
                self.sessions_map().remove(&new.id);
                return Err(e.into());
            }
            Ok(new)
        });
        let new = match stored {
            Ok(new) => new,
            Err(e) => {
                // Nothing was stored. The caller stops the process, which `sess` still has.
                eprintln!("auriga: failed to store the session after a clear: {e}");
                drop(clearing.done);
                return None;
            }
        };
        let before = new.policy.claude_permission_mode;
        let reported = mode.or(clearing.reported);
        let generation = {
            let mut old = sess.rt();
            let mut rt = next.rt();
            rt.generation = 1;
            rt.is_live = true;
            rt.keep = old.keep;
            rt.background = std::mem::take(&mut old.background);
            rt.configuring = std::mem::take(&mut old.configuring);
            rt.last_activity = Some(Instant::now());
            rt.at_most = before;
            old.is_live = false;
            old.generation += 1;
            rt.generation
        };
        *new_live = old_live.take();
        drop(old_live);
        self.emit(
            &sess.id,
            None,
            EventBody::SessionState {
                state: SessionState::Ended,
                limited: None,
            },
        );
        let id = new.id.clone();
        self.emit(
            &id,
            None,
            EventBody::SessionCreated {
                info: Box::new(new),
            },
        );
        // The new conversation never allows more than the one before it. No message is written to
        // the process before this, because `new_live` is still held.
        let more = |to: &ClaudePermissionMode| reported.is_none_or(|m| m.allows_more_than(*to));
        let back = match (before.filter(more), reported) {
            (Some(to), _) => Some(self.go_back(&next, &mut new_live, to, reported).await),
            (None, Some(mode)) => {
                if let Err(e) = self.record_setting(&id, Setting::PermissionMode(mode)) {
                    eprintln!("auriga: failed to store the permission mode of {id}: {e}");
                }
                None
            }
            (None, None) => None,
        };
        drop(new_live);
        let _ = clearing.done.send(Ok((id, back)));
        Some((next, generation))
    }

    /// Release the native session to another owner. Refuses while anything is running, and
    /// succeeds only once the process is gone.
    pub(super) async fn close_continued(&self, sess: &Arc<Sess>) -> Result<SessionInfo> {
        let _gate = sess.lifecycle.lock().await;
        let info = self.info(&sess.id)?;
        if info.state == SessionState::Ended {
            return Ok(info);
        }
        {
            let rt = sess.rt();
            if rt.current.is_some() || !rt.pending.is_empty() {
                return Err(CoreError::InvalidState(
                    "finish or interrupt the turn before closing".into(),
                ));
            }
            if rt.is_live && rt.background > 0 {
                return Err(CoreError::InvalidState(
                    "background work is still running".into(),
                ));
            }
        }
        self.detach(sess, None).await?;
        if sess.rt().detach_failed {
            return Err(CoreError::InvalidState(
                "the CLI process could not be confirmed stopped".into(),
            ));
        }
        // A turn the CLI began while it was stopping ends with it, not with the session.
        if let Some(turn) = sess.rt().current.take() {
            let _ = self
                .store()
                .set_turn_status(&turn, "interrupted", None, Some(&clock::now()));
        }
        self.transition(&sess.id, SessionState::Ended, None)?;
        self.info(&sess.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_owner_is_a_process_started_on_the_session() {
        let id = "11111111-2222-4333-8444-555555555555";
        const START: &str = "Mon Jan  5 09:00:00 2026";
        let listed = |args: &str| format!("  1 {START} /sbin/launchd\n 42 {START} {args}\n");
        let owner = |args: &str| owner_in(&listed(args), id, |_| Ok(None));
        for args in [
            format!("claude --resume {id}"),
            format!(
                "/opt/bin/claude -p --model m --resume={}",
                id.to_uppercase()
            ),
            format!("claude --session-id {id}"),
            format!("node /opt/lib/cli.js --resume {id}"),
            format!("/opt/claude/versions/2.1.9 --resume {id}"),
            format!("/opt/bin/.claude-wrapped --resume {id}"),
            format!("/Users/a b/My Apps/claude --resume {id}"),
        ] {
            assert_eq!(owner(&args), Some(42), "{args}");
        }
        for args in [
            "claude --resume 99999999-2222-4333-8444-555555555555".to_string(),
            format!("claude -p tell me about {id}"),
            format!("claude --resume {id} --fork-session"),
            "claude --resume".to_string(),
            format!("grep -r {id} notes"),
            format!("other-cli --resume {id}"),
        ] {
            assert_eq!(owner(&args), None, "{args}");
        }
        // The process says itself which session it has open now.
        let other = "99999999-2222-4333-8444-555555555555";
        let noted = |args: &str, session: &str, start: &str| {
            owner_in(&listed(args), id, |pid| {
                Ok((pid == 42).then(|| Note {
                    session_id: session.into(),
                    proc_start: start.into(),
                }))
            })
        };
        let resumed = format!("claude --resume {id}");
        assert_eq!(noted(&resumed, other, "Mon Jan 5 09:00:00 2026"), None);
        assert_eq!(
            noted(&format!("claude --resume {other}"), id, START),
            Some(42)
        );
        assert_eq!(noted("claude", id, ""), Some(42));
        // Half a note says nothing, so the process may have it.
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sessions")).unwrap();
        std::fs::write(dir.path().join("sessions/42.json"), r#"{"pid":42,"sess"#).unwrap();
        let read = |pid| read_note(Some(dir.path()), pid);
        assert_eq!(owner_in(&listed("claude"), id, read), Some(42));
        std::fs::remove_file(dir.path().join("sessions/42.json")).unwrap();
        assert_eq!(owner_in(&listed("claude"), id, read), None);
        // The note of an earlier process with this pid proves nothing.
        for start in ["Sun Jan  4 09:00:00 2026", ""] {
            assert_eq!(noted(&resumed, other, start), Some(42));
        }
    }
}
