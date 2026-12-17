//! Strict Codex opens use a private process. Neither a pooled server's environment nor
//! its loaded threads can override the expected account. Failed handshakes are torn down
//! before returning, including failures after a successful thread/resume.
use super::{CodexDriver, Incoming, Server, attach, thread_params};
use auriga_core::{SessionSpec, StrictCheck, StrictOpened};
use auriga_protocol::{Failure, FailureClass};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

fn lost(reason: &str) -> Failure {
    Failure::new(FailureClass::ResumeLost, reason)
}

fn canonical(path: &Path) -> Result<PathBuf, Failure> {
    if !path.is_absolute() {
        return Err(lost("expected an absolute Codex identity path"));
    }
    path.canonicalize()
        .map_err(|_| lost("missing Codex identity path"))
}

fn reported(v: &Value) -> Result<&str, Failure> {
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

#[derive(Default)]
struct History {
    ids: Vec<String>,
    seen: HashSet<String>,
}

impl History {
    fn extend(&mut self, turns: &Value, check: &StrictCheck) -> Result<(), Failure> {
        for turn in turns
            .as_array()
            .ok_or_else(|| lost("missing Codex turns"))?
        {
            let id = reported(&turn["id"])?;
            let source = check
                .history
                .as_ref()
                .is_some_and(|(n, _)| (self.ids.len() as u64) < *n);
            let status = turn["status"].as_str();
            if !self.seen.insert(id.to_owned())
                || !matches!(status, Some("completed" | "interrupted" | "failed"))
                || (source && status != Some("completed"))
                || turn.get("itemsView").is_some_and(|v| v != "full")
            {
                return Err(lost("duplicate, incomplete or active Codex turn"));
            }
            let items = turn["items"]
                .as_array()
                .ok_or_else(|| lost("missing Codex turn items"))?;
            if source
                && !(items.iter().any(|i| i["type"] == "userMessage")
                    && items.iter().any(|i| i["type"] == "agentMessage"))
            {
                return Err(lost("incomplete Codex conversation"));
            }
            self.ids.push(id.to_owned());
        }
        Ok(())
    }

    fn verify(self, check: &StrictCheck) -> Result<Vec<String>, Failure> {
        if let Some((count, last)) = &check.history {
            let count = usize::try_from(*count).map_err(|_| lost("invalid Codex turn count"))?;
            if count == 0
                || self.ids.get(count - 1) != Some(last)
                || (!check.reopen && self.ids.len() != count)
            {
                return Err(lost("Codex source turn count or last turn ID mismatch"));
            }
        }
        Ok(self.ids)
    }
}

/// Only turn IDs escape validation. The persisted transcript stays with Codex.
async fn history(
    server: &Server,
    result: &Value,
    check: &StrictCheck,
) -> Result<Vec<String>, Failure> {
    let thread = &result["thread"];
    let mut history = History::default();
    match thread.get("historyMode") {
        mode if mode.is_none_or(|m| m == "legacy") => {
            if !result["nextCursor"].is_null() || !thread["nextCursor"].is_null() {
                return Err(lost("truncated Codex history"));
            }
            history.extend(&thread["turns"], check)?;
        }
        Some(mode) if mode == "paginated" => {
            let mut params = json!({"threadId":thread["id"], "itemsView":"full", "sortDirection":"asc", "limit":100});
            let mut cursors = HashSet::new();
            loop {
                let page = server.call("thread/turns/list", params.clone()).await?;
                history.extend(&page["data"], check)?;
                if page["nextCursor"].is_null() {
                    break;
                }
                let cursor = reported(&page["nextCursor"])?;
                if !cursors.insert(cursor.to_owned())
                    || page["data"].as_array().is_none_or(Vec::is_empty)
                {
                    return Err(lost("invalid Codex history cursor"));
                }
                params["cursor"] = json!(cursor);
            }
        }
        _ => return Err(lost("unsupported Codex history mode")),
    }
    history.verify(check)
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
    let (result, path) = if let Some(id) = &spec.resume {
        if check.path.is_none() || (!check.reopen && check.history.is_none()) {
            return Err(lost("missing source identity for Codex import"));
        }
        let read = server
            .call("thread/read", json!({"threadId":id, "includeTurns":true}))
            .await?;
        let source = identity(spec, check, &read, false)?;
        let before = history(server, &read, check).await?;
        drop(read);
        // thread/read omits permissions. The latest persisted context is
        // independent evidence from before any resume override was applied.
        if check.source_policy.is_some()
            && let Some(last) = before.last()
        {
            super::source_policy::verify_rollout(&source, id, last, &spec.cwd).await?;
        }
        // Overrides would hide stale source settings. Resume only by native thread ID.
        params.as_object_mut().unwrap().remove("cwd");
        params.as_object_mut().unwrap().remove("model");
        params["excludeTurns"] = json!(false);
        let result = server.call("thread/resume", params).await?;
        let path = identity(spec, check, &result, true)?;
        if history(server, &result, check).await? != before {
            return Err(lost("Codex history changed during resume"));
        }
        (result, path)
    } else {
        if check.reopen || check.path.is_some() || check.history.is_some() {
            return Err(lost("cannot reopen Codex without its native ID"));
        }
        if let Some(effort) = &spec.effort {
            params["config"]["model_reasoning_effort"] = json!(effort);
        }
        let result = server.call("thread/start", params).await?;
        let path = identity(spec, check, &result, true)?;
        (result, path)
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
    Ok(StrictOpened {
        opened: attach(
            spec,
            server.clone(),
            native_id.clone(),
            Some(model),
            rx,
            Some(check),
        ),
        native_id,
        path: path
            .to_str()
            .ok_or_else(|| lost("invalid Codex path"))?
            .to_owned(),
    })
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
        };
        let check = StrictCheck {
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
