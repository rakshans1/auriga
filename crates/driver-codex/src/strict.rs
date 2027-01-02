//! Strict Codex opens use a private process. Neither a pooled server's environment nor
//! its loaded threads can override the expected account. Failed handshakes are torn down
//! before returning, including failures after a successful thread/resume.
use super::history::{History, Observed, history, rollout};
use super::{CodexDriver, Incoming, Server, attach, thread_params};
use auriga_core::{SessionSpec, StrictCheck, StrictOpened};
use auriga_protocol::{Failure, FailureClass, HistoryCommitment};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

pub(super) fn lost(reason: &str) -> Failure {
    Failure::new(FailureClass::ResumeLost, reason)
}

fn canonical(path: &Path) -> Result<PathBuf, Failure> {
    if !path.is_absolute() {
        return Err(lost("expected an absolute Codex identity path"));
    }
    path.canonicalize()
        .map_err(|_| lost("missing Codex identity path"))
}

pub(super) fn reported(v: &Value) -> Result<&str, Failure> {
    v.as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| lost("incomplete Codex thread identity"))
}

fn matches_setting(expected: Option<&str>, actual: &Value) -> bool {
    expected.is_none_or(|s| actual.as_str() == Some(s))
}

/// Verify stored metadata before resuming and verify the live identity again afterwards.
/// Never send a rollout path to thread/resume: Codex gives it precedence over threadId.
fn identity(
    spec: &SessionSpec,
    check: &StrictCheck,
    result: &Value,
    loaded: bool,
) -> Result<PathBuf, Failure> {
    let t = &result["thread"];
    let status = &t["status"]["type"];
    if !(status == "idle" || !loaded && status == "notLoaded")
        || t["ephemeral"] == true
        || t["canAcceptDirectInput"] == false
        || !t["attachedToThreadId"].is_null()
        || !t["parentThreadId"].is_null()
    {
        return Err(lost("Codex thread is not an idle independent session"));
    }
    if !matches_setting(spec.resume.as_deref(), &t["id"])
        || canonical(Path::new(reported(&t["cwd"])?))? != canonical(&spec.cwd)?
    {
        return Err(lost("Codex thread ID or working directory mismatch"));
    }
    for (key, expected) in [
        ("model", spec.model.as_deref()),
        ("reasoningEffort", spec.effort.as_deref()),
    ] {
        if (!t[key].is_null() && !matches_setting(expected, &t[key]))
            || (loaded && !matches_setting(expected, &result[key]))
        {
            return Err(lost("Codex model or reasoning effort mismatch"));
        }
    }
    if loaded && canonical(Path::new(reported(&result["cwd"])?))? != canonical(&spec.cwd)? {
        return Err(lost("Codex returned a different live working directory"));
    }
    let path = Path::new(reported(&t["path"])?);
    // A fresh thread may defer rollout creation until its first turn.
    let path = if spec.resume.is_none()
        && path
            .symlink_metadata()
            .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
    {
        // Codex may defer the entire sessions/YYYY/MM/DD subtree. Resolve
        // the existing prefix and only append ordinary missing components.
        if !path.is_absolute()
            || path
                .components()
                .any(|c| c == std::path::Component::ParentDir)
        {
            return Err(lost("invalid deferred rollout path"));
        }
        let ancestor = path
            .ancestors()
            .skip(1)
            .find(|p| {
                !p.symlink_metadata()
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
            })
            .filter(|p| p.is_dir())
            .ok_or_else(|| lost("invalid Codex rollout parent"))?;
        let suffix = path
            .strip_prefix(ancestor)
            .map_err(|_| lost("invalid Codex rollout path"))?;
        canonical(ancestor)?.join(suffix)
    } else {
        if !path.is_file() {
            return Err(lost("missing Codex rollout"));
        }
        canonical(path)?
    };
    let sessions = canonical(Path::new(&check.home))?.join("sessions");
    if path == sessions
        || !path.starts_with(sessions)
        || check.path.as_deref().is_some_and(|p| Path::new(p) != path)
    {
        return Err(lost("Codex rollout path or account mismatch"));
    }
    Ok(path)
}

// Apply the same profile to the initial handshake and every subsequent
// turn. The ordinary Ask mapping would grant workspace writes.
pub(super) fn read_only_params(p: &mut Value, turn: bool) {
    p["approvalPolicy"] = json!("on-request");
    p["approvalsReviewer"] = json!("user");
    if turn {
        p["sandboxPolicy"] = json!({"type":"readOnly","networkAccess":false});
    } else {
        p["sandbox"] = json!("read-only");
    }
}

fn verify_effective(result: &Value) -> Result<(), Failure> {
    let sandbox = &result["sandbox"];
    // Some versions explicitly report the default read scope. Do not
    // accept unrecognized permission descriptors or infer a missing flag.
    if result["approvalPolicy"] != "on-request"
        || result["approvalsReviewer"] != "user"
        || !(sandbox == &json!({"type":"readOnly","networkAccess":false})
            || sandbox
                == &json!({"type":"readOnly","access":{"type":"fullAccess"},"networkAccess":false}))
        || [
            "permissionProfile",
            "activePermissionProfile",
            "permissions",
            "sandboxPolicy",
        ]
        .iter()
        .any(|k| !result[k].is_null())
    {
        return Err(lost(
            "Codex did not confirm read-only, offline, user-reviewed on-request permissions",
        ));
    }
    Ok(())
}

async fn handshake(
    server: &Arc<Server>,
    spec: &SessionSpec,
    check: &StrictCheck,
) -> Result<StrictOpened, Failure> {
    if let Some(file) = &check.worker {
        use std::os::unix::fs::FileExt;
        let pid = server
            .pid
            .ok_or_else(|| lost("missing private server PID"))?;
        file.write_all_at(&pid.to_be_bytes(), 0)
            .and_then(|_| file.sync_all())
            .map_err(|_| lost("cannot persist private server PID"))?;
    }
    let home = server
        .codex_home
        .as_deref()
        .ok_or_else(|| lost("Codex did not report its home"))?;
    if canonical(Path::new(home))? != canonical(Path::new(&check.home))? {
        return Err(lost("Codex server opened the wrong account home"));
    }
    let mut params = thread_params(spec);
    if check.source_policy.is_some() {
        if spec.policy.mode != auriga_protocol::PolicyMode::Ask
            || spec.policy.network
            || !spec.policy.allow_dirs.is_empty()
            || spec.policy.allow_api_keys
        {
            return Err(lost("incompatible Codex read-only policy"));
        }
        read_only_params(&mut params, false);
    }
    if check.reopen != check.commitment.is_some()
        || check.commitment.as_ref().is_some_and(|c| c.pending)
    {
        return Err(lost("missing or pending Codex history checkpoint"));
    }
    let (result, path, commitment) = if let Some(id) = &spec.resume {
        if check.path.is_none() || (!check.reopen && check.history.is_none()) {
            return Err(lost("missing source identity for Codex import"));
        }
        let read = server
            .call("thread/read", json!({"threadId":id, "includeTurns":true}))
            .await?;
        let source = identity(spec, check, &read, false)?;
        let before = history(server, &read, check).await?;
        drop(read);
        if let Some(expected) = &check.commitment {
            before.verify_commitment(expected)?;
        }
        let bytes = rollout(&source, check.commitment.as_ref(), false, id, None).await?;
        let commitment = check
            .commitment
            .clone()
            .unwrap_or_else(|| before.commitment(bytes));
        // thread/read omits permissions. The latest persisted context is
        // independent evidence from before any resume override was applied.
        if check.source_policy.is_some()
            && let Some(last) = before.last()
        {
            super::source_policy::verify_rollout(
                &source,
                id,
                last,
                &spec.cwd,
                before.last_interrupted(),
            )
            .await?;
        }
        // Overrides would hide stale source settings. Resume only by native thread ID.
        params.as_object_mut().unwrap().remove("cwd");
        params.as_object_mut().unwrap().remove("model");
        params["excludeTurns"] = json!(false);
        let result = server.call("thread/resume", params).await?;
        let path = identity(spec, check, &result, true)?;
        history(server, &result, check)
            .await?
            .verify_commitment(&commitment)?;
        rollout(&path, Some(&commitment), false, id, None).await?;
        (result, path, commitment)
    } else {
        if check.reopen || check.path.is_some() || check.history.is_some() {
            return Err(lost("cannot reopen Codex without its native ID"));
        }
        if let Some(effort) = &spec.effort {
            params["config"]["model_reasoning_effort"] = json!(effort);
        }
        let result = server.call("thread/start", params).await?;
        let path = identity(spec, check, &result, true)?;
        // Codex 0.177 advertises paginated history on an empty thread/start
        // but refuses turns/list until the first rollout is materialized.
        // Only this brand-new writer can prove emptiness without a list RPC.
        let thread = &result["thread"];
        let deferred = thread["historyMode"] == "paginated"
            && path
                .symlink_metadata()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound);
        let fresh = if deferred {
            if !thread["turns"].as_array().is_some_and(Vec::is_empty)
                || !thread["nextCursor"].is_null()
                || !result["nextCursor"].is_null()
                || thread["preview"] != ""
            {
                return Err(lost("unverified deferred Codex history"));
            }
            History::default()
        } else {
            history(server, &result, check).await?
        };
        if fresh.last().is_some() {
            return Err(lost("fresh Codex thread returned existing messages"));
        }
        let bytes = rollout(&path, None, true, reported(&result["thread"]["id"])?, None).await?;
        if deferred && bytes.0 != 0 {
            return Err(lost("deferred Codex history changed during start"));
        }
        let commitment = fresh.commitment(bytes);
        (result, path, commitment)
    };
    if check.source_policy.is_some() {
        verify_effective(&result)?;
    }
    let native_id = reported(&result["thread"]["id"])?.to_owned();
    let model = reported(&result["model"])?.to_owned();
    let (tx, mut rx) = mpsc::unbounded_channel();
    server.register(&native_id, tx)?;
    // Notifications can race the RPC reply. Never replay pre-attachment output
    // or accept a writer already producing events on this thread.
    while let Ok(event) = rx.try_recv() {
        match event {
            Incoming::Notification(method, params)
                if !method.starts_with("turn/")
                    && !method.starts_with("item/")
                    && !(method == "thread/status/changed"
                        && params["status"]["type"] != "idle") => {}
            Incoming::RateLimits(_) => {}
            _ => return Err(lost("unexpected activity while adopting Codex thread")),
        }
    }
    let mut bound_spec = spec.clone();
    bound_spec.env.clear();
    bound_spec.resume = Some(native_id.clone());
    let bound = Binding {
        spec: bound_spec,
        check: StrictCheck {
            worker: None,
            path: Some(path.display().to_string()),
            reopen: true,
            ..check.clone()
        },
        observed: Default::default(),
        deferred: spec.resume.is_none() && commitment.rollout_bytes == 0,
    };
    Ok(StrictOpened {
        commitment,
        opened: attach(
            spec,
            server.clone(),
            native_id.clone(),
            Some(model),
            rx,
            Some(bound),
        ),
        native_id,
        path: path
            .to_str()
            .ok_or_else(|| lost("invalid Codex path"))?
            .to_owned(),
    })
}

pub(super) struct Binding {
    spec: SessionSpec,
    pub(super) check: StrictCheck,
    pub(super) observed: Arc<std::sync::Mutex<Observed>>,
    deferred: bool,
}

impl Binding {
    pub(super) async fn verify(
        &self,
        server: &Server,
        previous: &HistoryCommitment,
        appended: Option<Observed>,
    ) -> Result<HistoryCommitment, Failure> {
        let thread = self
            .spec
            .resume
            .as_deref()
            .ok_or_else(|| lost("missing Codex binding"))?;
        let path = Path::new(
            self.check
                .path
                .as_deref()
                .ok_or_else(|| lost("missing Codex path"))?,
        );
        if appended.is_none()
            && self.deferred
            && previous.turn_count == 0
            && previous.rollout_bytes == 0
            && path
                .symlink_metadata()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        {
            // Codex cannot read a fresh thread until it writes the first rollout.
            History::default().verify_commitment(previous)?;
            rollout(path, Some(previous), true, thread, None).await?;
            return Ok(previous.clone());
        }
        let read = server
            .call(
                "thread/read",
                json!({"threadId":thread,"includeTurns":true}),
            )
            .await
            .map_err(|_| lost("cannot read Codex history"))?;
        let source = identity(&self.spec, &self.check, &read, false)?;
        let current = history(server, &read, &self.check)
            .await
            .map_err(|_| lost("cannot verify Codex history"))?;
        drop(read);
        if let Some(turn) = &appended {
            current.verify_append(previous, turn)?;
        } else {
            current.verify_commitment(previous)?;
        }
        if self.check.source_policy.is_some()
            && let Some(last) = current.last()
        {
            super::source_policy::verify_rollout(
                &source,
                thread,
                last,
                &self.spec.cwd,
                current.last_interrupted(),
            )
            .await?;
        }
        let bytes = rollout(&source, Some(previous), false, thread, appended).await?;
        Ok(current.commitment(bytes))
    }
}

pub(super) async fn open(
    driver: &CodexDriver,
    mut spec: SessionSpec,
    check: StrictCheck,
) -> Result<StrictOpened, Failure> {
    let configured = spec
        .account
        .dir
        .as_ref()
        .or_else(|| spec.env.get("CODEX_HOME"))
        .map(PathBuf::from)
        .or_else(|| spec.env.get("HOME").map(|h| Path::new(h).join(".codex")))
        .ok_or_else(|| lost("missing Codex home"))?;
    if spec.account.provider.as_str() != super::PROVIDER
        || canonical(&configured)? != Path::new(&check.home)
    {
        return Err(lost("Codex account or home mismatch"));
    }
    spec.env.insert("CODEX_HOME".into(), check.home.clone());
    let bin = driver.resolve(spec.env.get("PATH").map(String::as_str).unwrap_or_default())?;
    let server = Server::spawn(&bin, &spec.env).await?;
    let result = tokio::time::timeout(Duration::from_secs(60), handshake(&server, &spec, &check))
        .await
        .unwrap_or_else(|_| {
            Err(Failure::new(
                FailureClass::Timeout,
                "Codex identity verification timed out",
            ))
        });
    if result.is_err() {
        server.stop_exclusive().await?;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use auriga_protocol::rpc::Account;

    #[test]
    fn only_fresh_threads_may_defer_the_rollout_directory() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let mut spec = SessionSpec {
            session: "example".into(),
            cwd: cwd.clone(),
            model: None,
            effort: None,
            policy: Default::default(),
            account: Account {
                id: "default".into(),
                provider: "codex".into(),
                dir: None,
            },
            resume: None,
            env: Default::default(),
            from_shell: Vec::new(),
            cli_path: None,
        };
        let check = StrictCheck {
            commitment: None,
            source_policy: None,
            home: cwd.display().to_string(),
            path: None,
            history: None,
            reopen: false,
            worker: None,
        };
        let path = cwd.join("sessions/2030/01/01/rollout.jsonl");
        let mut result = json!({"cwd":cwd,"model":"example","thread":{"id":"example","status":{"type":"idle"},"cwd":cwd,"path":path}});
        assert_eq!(identity(&spec, &check, &result, true).unwrap(), path);
        assert!(!cwd.join("sessions").exists());
        spec.resume = Some("example".into());
        assert!(identity(&spec, &check, &result, true).is_err());
        spec.resume = None;
        for invalid in ["sessions/../other.jsonl", "other/rollout.jsonl", "sessions"] {
            result["thread"]["path"] = json!(cwd.join(invalid));
            assert!(identity(&spec, &check, &result, true).is_err());
        }
    }
}
