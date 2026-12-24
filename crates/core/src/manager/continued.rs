//! Sessions that continue a native conversation auriga did not create, such as one from the
//! provider's own terminal UI. The history belongs to that conversation, so these sessions keep
//! its native id or fail: they never fall back to a fresh one.
use super::*;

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

/// The pid of a process, in `ps -o pid=,args=` lines, that was started on this native session.
fn owner_in(processes: &str, native: &str) -> Option<u32> {
    processes.lines().find_map(|line| {
        let mut words = line.split_whitespace();
        let pid = words.next()?.parse().ok()?;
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
/// may have missed one, and the process of a daemon that died can outlive it.
async fn no_other_owner(native: &str) -> std::result::Result<(), Failure> {
    let deadline = tokio::time::Instant::now() + OWNER_GRACE;
    loop {
        // Not tokio's process: that needs SIGCHLD, which a daemon started with blocked signals never gets.
        let listed = tokio::task::spawn_blocking(|| {
            std::process::Command::new("/bin/ps")
                .args(["-axww", "-o", "pid=,args="])
                .stdin(std::process::Stdio::null())
                .output()
        })
        .await;
        let why = match listed {
            Ok(Ok(o)) if o.status.success() => {
                match owner_in(&String::from_utf8_lossy(&o.stdout), native) {
                    None => return Ok(()),
                    Some(pid) => format!("process {pid} still has this session open"),
                }
            }
            _ => "the running processes could not be listed".into(),
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(Failure::new(FailureClass::ProviderError, why));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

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
        {
            let _one = inner.continuing.lock().await;
            if let Some(open) = inner.store().open_native(&info.provider, &native)? {
                return Err(CoreError::InvalidState(format!(
                    "{native} is already open as {open}"
                )));
            }
            no_other_owner(&native).await?;
            // Prove the resume before anything is recorded. A failure leaves no session behind.
            inner.make_room(&info.id).await;
            let opened = driver
                .open(inner.spec(&info)?)
                .await
                .map_err(CoreError::Failure)?;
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
        }
        let turn = match input {
            Some(input) => Some(inner.clone().start_turn(&info.id, input, false).await?.turn),
            None => None,
        };
        Ok(SessionCreateResult {
            session: inner.info(&info.id)?,
            turn,
        })
    }
}

impl Inner {
    /// Before a continued session gets a process again.
    pub(super) async fn sole_owner(&self, info: &SessionInfo) -> std::result::Result<(), Failure> {
        match &info.native_id {
            Some(native) if info.continued => no_other_owner(native).await,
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
        let owner = |args: &str| owner_in(&format!("  1 /sbin/launchd\n 42 {args}\n"), id);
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
    }
}
