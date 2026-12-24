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
        {
            let _one = inner.continuing.lock().await;
            if let Some(open) = inner.store().open_native(&info.provider, &native)? {
                return Err(CoreError::InvalidState(format!(
                    "{native} is already open as {open}"
                )));
            }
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
            Some(input) => Some(self.start_turn(&info.id, input).await?.turn),
            None => None,
        };
        Ok(SessionCreateResult {
            session: inner.info(&info.id)?,
            turn,
        })
    }
}

impl Inner {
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
