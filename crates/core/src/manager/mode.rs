//! The permission mode Claude is in. It is stored as Claude reports it, except where that would give
//! a session more than anybody chose for it: then Claude is told to go back, or its process ends.
use super::*;
use tokio::task::JoinHandle;

impl Inner {
    /// Claude reported its permission mode. A process that is being stopped has no say any more.
    /// `held`: the report came during a clear that Claude refused, and nobody chose that mode either.
    pub(super) async fn follow_mode(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        mode: ClaudePermissionMode,
        held: bool,
    ) {
        let id = &sess.id;
        let Ok(info) = self.info(id) else { return };
        let Some(stored) = info.policy.claude_permission_mode else {
            // Under auriga's own policy the mode only carries that policy out.
            return;
        };
        let bypass = ClaudePermissionMode::BypassPermissions;
        // Nobody chose it for this session, at its start or later.
        let unexpected = mode == bypass && stored != bypass && !info.policy.claude_bypass_available;
        let more = mode.allows_more_than(stored);
        let too_much = {
            let mut rt = sess.rt();
            if !rt.is_live {
                return;
            }
            if let Some(clearing) = &mut rt.clearing {
                // Which conversation it is for shows with the answer to the clear.
                clearing.reported = Some(mode);
                if more {
                    return;
                }
            }
            // From before Claude read the request to go back.
            if more && rt.going_back.is_some() {
                return;
            }
            more && held || unexpected || rt.at_most.is_some_and(|m| mode.allows_more_than(m))
        };
        if too_much {
            let mut live = sess.live.lock().await;
            if live.is_some() {
                self.go_back(sess, &mut live, stored, Some(mode)).await;
            }
            return;
        }
        if let Err(e) = self.record_setting(id, Setting::PermissionMode(mode)) {
            eprintln!("auriga: failed to store the permission mode of {id}: {e}");
        }
    }

    /// Tell Claude to go back to the mode `to`, before anything else is written to it: the caller
    /// holds `live`. The task ends when Claude has confirmed it, or its process is stopped.
    pub(super) async fn go_back(
        self: &Arc<Self>,
        sess: &Arc<Sess>,
        live: &mut Option<Box<dyn Live>>,
        to: ClaudePermissionMode,
        from: Option<ClaudePermissionMode>,
    ) -> JoinHandle<()> {
        let key = clock::new_id("set");
        let (done, answer) = oneshot::channel();
        let (generation, again) = {
            let mut rt = sess.rt();
            rt.configuring.insert(key.clone(), done);
            rt.going_back = Some((key.clone(), to));
            (rt.generation, std::mem::replace(&mut rt.went_back, true))
        };
        let refused = |why: &str| Failure::new(FailureClass::ProviderError, why);
        let asked = match live.as_mut() {
            _ if again => Err(refused("it left that mode again")),
            Some(l) => l.configure(&key, &Setting::PermissionMode(to)).await,
            None => Err(refused("the CLI process exited")),
        };
        let (inner, sess) = (self.clone(), sess.clone());
        tokio::spawn(async move {
            let why = match asked {
                Err(f) => f.message,
                Ok(()) => match tokio::time::timeout(inner.cfg.configure_timeout, answer).await {
                    Ok(Ok(Ok(()))) => {
                        if let Some(from) = from {
                            let message = format!(
                                "Claude went to `{}` by itself. It is back in `{}`.",
                                from.as_str(),
                                to.as_str()
                            );
                            inner.notice(
                                &sess.id,
                                None,
                                NoticeLevel::Warning,
                                "mode_set_back",
                                message,
                            );
                        }
                        return;
                    }
                    Ok(Ok(Err(f))) => f.message,
                    // The process ended.
                    Ok(Err(_)) => return,
                    Err(_) => "it did not answer".into(),
                },
            };
            let work = {
                let mut rt = sess.rt();
                rt.configuring.remove(&key);
                // Another process, or somebody chose a mode meanwhile and Claude is in it.
                if rt.generation != generation
                    || rt.going_back.as_ref().is_none_or(|(k, _)| *k != key)
                {
                    return;
                }
                rt.background > 0
            };
            let stopped = inner.detach(&sess, None).await.is_ok();
            let message = format!(
                "Claude did not go back to `{}`: {why}. {}",
                to.as_str(),
                match (stopped, work) {
                    (true, false) =>
                        "Its process was stopped. The next message starts it in that mode.",
                    (true, true) =>
                        "Its process was stopped, and its background work with it. The next message starts it in that mode.",
                    _ => "Its process could not be confirmed stopped.",
                }
            );
            inner.notice(
                &sess.id,
                None,
                NoticeLevel::Warning,
                "mode_not_set",
                message,
            );
        })
    }

    /// Claude answered a request for a setting. An answer to `go_back` that names a mode with more
    /// than was asked for is a refusal. A mode somebody chose is theirs from here on.
    pub(super) fn went_back(
        &self,
        sess: &Arc<Sess>,
        key: &str,
        result: std::result::Result<Setting, Failure>,
    ) -> std::result::Result<Setting, Failure> {
        let Ok(Setting::PermissionMode(mode)) = result else {
            return result;
        };
        let mut rt = sess.rt();
        match rt.going_back.as_ref().filter(|(k, _)| k == key) {
            Some((_, to)) if mode.allows_more_than(*to) => {
                return Err(Failure::new(
                    FailureClass::ProviderError,
                    format!("it is in `{}`", mode.as_str()),
                ));
            }
            Some(_) => {}
            None => rt.at_most = None,
        }
        rt.going_back = None;
        Ok(Setting::PermissionMode(mode))
    }
}
