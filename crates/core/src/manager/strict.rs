//! Strict sessions are published only after Codex has proved their identity. The
//! database owns the binding across restarts. An advisory lock also excludes
//! concurrent strict owners using other stores under the same Codex home.
use super::*;
use crate::{Opened, StrictCheck};
use std::fs::File;

fn invalid(message: &str) -> CoreError {
    CoreError::InvalidParams(message.into())
}

fn canonical(path: &str, directory: bool) -> Result<String> {
    let p = Path::new(path);
    if !p.is_absolute() || !(if directory { p.is_dir() } else { p.is_file() }) {
        return Err(invalid("expected an existing absolute path"));
    }
    p.canonicalize()
        .ok()
        .and_then(|p| p.into_os_string().into_string().ok())
        .ok_or_else(|| invalid("cannot resolve strict session path"))
}

fn claim(home: &str, id: &str) -> Result<File> {
    let uuid = uuid::Uuid::parse_str(id).map_err(|_| invalid("invalid Codex thread UUID"))?;
    if uuid.is_nil() || uuid.to_string() != id {
        return Err(invalid("expected a canonical nonzero Codex thread UUID"));
    }
    // Never unlink lock files: a competing opener could lock a different inode.
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(Path::new(home).join(format!(".auriga-{uuid}.lock")))
        .map_err(|_| CoreError::InvalidState("cannot open Codex ownership lock".into()))?;
    lock.try_lock().map_err(|e| match e {
        std::fs::TryLockError::WouldBlock => {
            CoreError::InvalidState("Codex thread already locked".into())
        }
        std::fs::TryLockError::Error(e) => {
            CoreError::InvalidState(format!("cannot lock Codex thread: {e}"))
        }
    })?;
    Ok(lock)
}

// Closing the last local descriptor may leave the lock held by a
// duplicate inherited during a concurrent spawn. Release it explicitly
// after the durable transition, retaining the handle on error for retry.
fn release(owner: &mut Option<File>) -> Result<()> {
    if let Some(lock) = owner {
        lock.unlock()
            .map_err(|e| CoreError::InvalidState(format!("cannot unlock Codex thread: {e}")))?;
        *owner = None;
    }
    Ok(())
}

fn lost(reason: &str) -> Failure {
    Failure::new(FailureClass::ResumeLost, reason)
}

pub(super) fn clean(info: &SessionInfo) -> Result<&HistoryCommitment> {
    info.history_commitment
        .as_ref()
        .filter(|h| !h.pending)
        .ok_or_else(|| lost("strict history missing or unresolved").into())
}

impl SessionManager {
    /// A cold proof, even when this daemon already has the thread attached.
    /// Never disturb the owner of a live request or implicitly retry a send.
    pub async fn verify_session(&self, id: &SessionId) -> Result<SessionInfo> {
        let inner = &self.inner;
        let sess = inner.sess(id)?;
        let _gate = sess.lifecycle.lock().await;
        let info = inner.info(id)?;
        if !info.strict_resume
            || !matches!(info.state, SessionState::Idle | SessionState::Done)
            || sess.rt().current.is_some()
            || !sess.rt().pending.is_empty()
        {
            return Err(CoreError::InvalidState(
                "verification requires a quiescent strict session".into(),
            ));
        }
        let proof = clean(&info)?;
        // Codex may defer its first rollout until the first prompt. Detaching
        // that sole live writer would destroy the very thread being checked.
        if proof.turn_count == 0 && info.path.as_deref().is_none_or(|p| !Path::new(p).is_file()) {
            return Err(lost("no durable rollout for an empty Codex thread").into());
        }
        inner.ensure_claim(&sess, &info)?;
        inner.detach(&sess, None).await?;
        inner.make_room(id).await;
        let mut slot = sess.live.lock().await;
        let opened = inner.reopen_strict(&sess, &info).await?;
        inner.install(&sess, &mut slot, opened);
        inner.info(id)
    }

    /// Verify and attach to existing history without issuing a turn.
    pub(super) async fn import_once(
        &self,
        p: SessionImportParams,
        operation: Option<(&str, Arc<File>)>,
    ) -> Result<SessionCreateResult> {
        if p.expected_turn_count == 0
            || p.expected_last_turn_id.trim().is_empty()
            || p.model.trim().is_empty()
            || p.account.as_str().trim().is_empty()
        {
            return Err(invalid(
                "import requires account, model and complete history identity",
            ));
        }
        let create = SessionCreateParams {
            resume: None,
            source_policy: p.source_policy,
            provider: p.provider,
            account: Some(p.account),
            home: Some(p.home),
            strict_resume: true,
            cwd: p.cwd,
            model: Some(p.model),
            effort: p.effort,
            policy: p.policy,
            labels: p.labels,
            env: Default::default(),
            input: None,
        };
        let mut info = self.new_session(create)?;
        info.native_id = Some(p.native_id);
        info.path = Some(canonical(&p.path, false)?);
        info.expected_turn_count = Some(p.expected_turn_count);
        info.expected_last_turn_id = Some(p.expected_last_turn_id);
        self.create_strict(info, operation).await
    }

    pub(super) async fn create_strict(
        &self,
        mut info: SessionInfo,
        operation: Option<(&str, Arc<File>)>,
    ) -> Result<SessionCreateResult> {
        let inner = &self.inner;
        info.cwd = canonical(&info.cwd, true)?;
        let (spec, mut check) = inner.strict_spec(&info, false)?;
        check.worker = operation.as_ref().map(|(_, guard)| guard.clone());
        info.home = Some(check.home.clone());
        let mut lock = None;
        if let Some(id) = &info.native_id {
            if inner.store().native_owned(id)? {
                return Err(CoreError::InvalidState("Codex thread already owned".into()));
            }
            lock = Some(claim(&check.home, id)?);
        }
        inner.make_room(&info.id).await;
        let verified = inner
            .driver(&info.provider)?
            .open_strict(spec, check)
            .await?;
        let opened = verified.opened;
        let prepare = || -> Result<File> {
            if info
                .native_id
                .as_ref()
                .is_some_and(|id| id != &verified.native_id)
                || info.path.as_ref().is_some_and(|p| p != &verified.path)
            {
                return Err(CoreError::InvalidState(
                    "Codex returned a different binding".into(),
                ));
            }
            match lock {
                Some(lock) => Ok(lock),
                None => claim(info.home.as_deref().unwrap(), &verified.native_id),
            }
        };
        let lock = match prepare() {
            Ok(l) => l,
            Err(e) => {
                opened.live.close().await?;
                return Err(e);
            }
        };
        info.history_commitment = Some(verified.commitment);
        info.native_id = Some(verified.native_id);
        info.path = Some(verified.path);
        // Publish the runtime and durable binding together. Readers of a newly
        // inserted row cannot race an uninitialized live slot.
        let sess = Arc::new(Sess::new(info.id.clone()));
        let mut slot = sess.live.lock().await;
        sess.rt().owner = Some(lock);
        let inserted: Result<()> = (|| {
            let mut sessions = inner.sessions_map();
            let store = inner.store();
            if let Some((id, _)) = &operation {
                if !store.commit_import(id, &info)? {
                    return Err(CoreError::InvalidState(
                        "migration cancelled before publication".into(),
                    ));
                }
            } else {
                store.insert_session(&info)?;
            }
            sessions.insert(info.id.clone(), sess.clone());
            Ok(())
        })();
        if let Err(e) = inserted {
            opened.live.close().await?;
            return Err(e);
        }
        info.live = true;
        inner.emit(
            &info.id,
            None,
            EventBody::SessionCreated {
                info: Box::new(info.clone()),
            },
        );
        inner.install(&sess, &mut slot, opened);
        drop(slot);
        Ok(SessionCreateResult {
            session: inner.info(&info.id)?,
            turn: None,
            missing: Vec::new(),
        })
    }
}

impl Inner {
    /// Serialize validation, durable intent and send under the same native writer lock.
    pub(super) async fn begin_history(&self, id: &SessionId, live: &mut dyn Live) -> Result<()> {
        let info = self.info(id)?;
        let previous = clean(&info)?;
        live.verify_history(previous).await?;
        let pending = HistoryCommitment {
            pending: true,
            ..previous.clone()
        };
        self.store().update_history(id, previous, &pending)?;
        Ok(())
    }

    pub(super) async fn complete_history(
        &self,
        sess: &Sess,
        generation: u64,
        turn: &TurnId,
        status: TurnStatus,
    ) -> Result<()> {
        let mut slot = sess.live.lock().await;
        let live = slot
            .as_mut()
            .ok_or_else(|| lost("strict writer disappeared"))?;
        let pending = self
            .info(&sess.id)?
            .history_commitment
            .filter(|c| c.pending)
            .ok_or_else(|| lost("missing strict send intent"))?;
        let next = live.history_checkpoint(&pending, status).await?;
        {
            let rt = sess.rt();
            if rt.generation != generation || rt.current.as_ref() != Some(turn) || !rt.is_live {
                return Err(lost("strict writer changed before checkpoint").into());
            }
        }
        self.store().update_history(&sess.id, &pending, &next)?;
        Ok(())
    }

    fn strict_spec(&self, info: &SessionInfo, reopen: bool) -> Result<(SessionSpec, StrictCheck)> {
        if info.provider.as_str() != "codex"
            || !info.env.is_empty()
            || info.model.as_ref().is_some_and(|s| s.trim().is_empty())
            || info.effort.as_ref().is_some_and(|s| s.trim().is_empty())
        {
            return Err(invalid(
                "strict sessions require Codex, nonempty settings and no env overrides",
            ));
        }
        if info.source_policy.is_some()
            && (info.policy.mode != PolicyMode::Ask
                || info.policy.network
                || !info.policy.allow_dirs.is_empty()
                || info.policy.allow_api_keys)
        {
            return Err(invalid(
                "read-only adoption requires ask, network disabled, no additional directories or API keys",
            ));
        }
        let mut spec = self.spec(info)?;
        let configured = spec
            .account
            .dir
            .clone()
            .or_else(|| spec.env.get("CODEX_HOME").cloned())
            .or_else(|| spec.env.get("HOME").map(|h| format!("{h}/.codex")))
            .ok_or_else(|| invalid("missing Codex home"))?;
        let home = canonical(&configured, true)?;
        if let Some(expected) = &info.home
            && canonical(expected, true)? != home
        {
            return Err(invalid("Codex home does not match account"));
        }
        if reopen
            && (info.native_id.is_none()
                || info.path.is_none()
                || info.home.as_ref() != Some(&home)
                || canonical(&info.cwd, true)? != info.cwd
                || info.expected_turn_count.is_some() != info.expected_last_turn_id.is_some())
        {
            return Err(invalid("strict session binding is missing or stale"));
        }
        spec.env.insert("CODEX_HOME".into(), home.clone());
        Ok((
            spec,
            StrictCheck {
                commitment: info.history_commitment.clone(),
                source_policy: info.source_policy,
                home,
                path: info.path.clone(),
                history: info
                    .expected_turn_count
                    .zip(info.expected_last_turn_id.clone()),
                reopen,
                worker: None,
            },
        ))
    }

    // A registered account directory can change while a private server stays
    // alive. Check the binding for queued turns and steering as well as opens.
    pub(super) fn verify_live_binding(&self, info: &SessionInfo) -> Result<()> {
        self.strict_spec(info, true)?;
        if info.expected_turn_count.is_some() {
            let path = info
                .path
                .as_deref()
                .ok_or_else(|| invalid("missing rollout"))?;
            if canonical(path, false)? != path {
                return Err(invalid("Codex rollout moved"));
            }
        }
        Ok(())
    }

    pub(super) async fn reopen_strict(&self, sess: &Sess, info: &SessionInfo) -> Result<Opened> {
        let expected = clean(info)?;
        let (spec, mut check) = self.strict_spec(info, true)?;
        self.ensure_claim(sess, info)?;
        check.worker = self.previous_writer(&info.id)?;
        let verified = self
            .driver(&info.provider)?
            .open_strict(spec, check)
            .await?;
        if &verified.commitment != expected
            || Some(&verified.native_id) != info.native_id.as_ref()
            || Some(&verified.path) != info.path.as_ref()
        {
            verified.opened.live.close().await?;
            return Err(CoreError::InvalidState(
                "Codex returned a different binding".into(),
            ));
        }
        Ok(verified.opened)
    }

    fn ensure_claim(&self, sess: &Sess, info: &SessionInfo) -> Result<()> {
        let mut rt = sess.rt();
        if rt.detach_failed {
            return Err(CoreError::InvalidState(
                "Codex detach was not confirmed".into(),
            ));
        }
        if rt.owner.is_none() {
            rt.owner = Some(claim(
                info.home
                    .as_deref()
                    .ok_or_else(|| invalid("missing Codex home"))?,
                info.native_id
                    .as_deref()
                    .ok_or_else(|| invalid("missing Codex thread"))?,
            )?);
        }
        Ok(())
    }

    pub(super) async fn close_strict(&self, sess: &Arc<Sess>) -> Result<SessionInfo> {
        let _gate = sess.lifecycle.lock().await;
        let info = self.info(&sess.id)?;
        if info.state == SessionState::Ended {
            release(&mut sess.rt().owner)?;
            return Ok(info);
        }
        if !matches!(info.state, SessionState::Idle | SessionState::Done)
            || sess.rt().current.is_some()
        {
            return Err(CoreError::InvalidState(
                "finish the strict turn before closing".into(),
            ));
        }
        self.ensure_claim(sess, &info)?;
        self.detach(sess, None).await?;
        let _guard = self.previous_writer(&info.id)?;
        self.ensure_claim(sess, &info)?;
        self.transition(&sess.id, SessionState::Ended, None)?;
        release(&mut sess.rt().owner)?;
        self.info(&sess.id)
    }
}

#[cfg(test)]
mod lock_tests {
    use super::*;

    #[test]
    fn release_does_not_wait_for_a_duplicate_descriptor_to_close() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path().to_str().unwrap();
        let id = "00000000-0000-7000-8000-000000000001";
        let mut owner = Some(claim(home, id).unwrap());
        let duplicate = owner.as_ref().unwrap().try_clone().unwrap();
        assert!(claim(home, id).is_err());
        release(&mut owner).unwrap();
        let next = claim(home, id).unwrap();
        drop(duplicate);
        assert!(claim(home, id).is_err());
        drop(next);
    }
}
