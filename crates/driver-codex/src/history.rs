//! Bind semantic Codex messages and the separately persisted rollout to a
//! checkpoint. Item IDs and timestamps can change when Codex reloads a thread.
use super::{
    Server,
    strict::{lost, reported},
};
use auriga_core::StrictCheck;
use auriga_protocol::{Failure, HistoryCommitment, TurnStatus};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{File, Metadata},
    io::{BufRead, BufReader, Read},
    os::unix::fs::MetadataExt,
    path::Path,
};

#[derive(Default)]
pub(super) struct History {
    digest: Sha256,
    prefix: Sha256,
    last_inputs: Vec<String>,
    last_answers: Vec<String>,
    ids: Vec<String>,
    interrupted: Vec<String>,
    seen: HashSet<String>,
}

impl History {
    pub(super) fn last(&self) -> Option<&str> {
        self.ids.last().map(String::as_str)
    }

    pub(super) fn last_interrupted(&self) -> bool {
        self.last()
            .is_some_and(|id| self.interrupted.last().is_some_and(|last| last == id))
    }

    pub(super) fn verify_append(
        &self,
        previous: &HistoryCommitment,
        turn: &Observed,
    ) -> Result<(), Failure> {
        let mut expected = previous.interrupted_turn_ids.clone();
        if turn.terminal == Some(TurnStatus::Interrupted) {
            expected.push(turn.id.clone());
        }
        if turn.invalid
            || turn.terminal.is_none()
            || turn.inputs.is_empty()
            || self.interrupted != expected
            || self.last() != Some(turn.id.as_str())
            || previous.turn_count.checked_add(1) != Some(self.ids.len() as u64)
            || hex(&self.prefix) != previous.sha256
            || self.last_inputs != turn.inputs
            || self.last_answers != turn.answers
        {
            return Err(lost(
                "Codex appended turn does not match the verified conversation",
            ));
        }
        Ok(())
    }

    pub(super) fn verify_commitment(&self, expected: &HistoryCommitment) -> Result<(), Failure> {
        if expected.pending
            || self.interrupted != expected.interrupted_turn_ids
            || self.ids.len() as u64 != expected.turn_count
            || hex(&self.digest) != expected.sha256
        {
            return Err(lost("Codex history differs from the durable checkpoint"));
        }
        Ok(())
    }

    pub(super) fn commitment(
        &self,
        (rollout_bytes, rollout_sha256): (u64, String),
    ) -> HistoryCommitment {
        HistoryCommitment {
            turn_count: self.ids.len() as u64,
            interrupted_turn_ids: self.interrupted.clone(),
            sha256: hex(&self.digest),
            rollout_bytes,
            rollout_sha256,
            pending: false,
        }
    }

    fn extend(&mut self, turns: &Value) -> Result<(), Failure> {
        for turn in turns
            .as_array()
            .ok_or_else(|| lost("missing Codex turns"))?
        {
            let id = reported(&turn["id"])?;
            let status = reported(&turn["status"])?;
            if !self.seen.insert(id.to_owned())
                || !matches!(status, "completed" | "interrupted")
                || turn.get("itemsView").is_some_and(|v| v != "full")
            {
                return Err(lost("duplicate, incomplete or active Codex turn"));
            }
            let items = turn["items"]
                .as_array()
                .ok_or_else(|| lost("missing Codex turn items"))?;
            self.last_inputs.clear();
            self.last_answers.clear();
            let mut messages = Vec::new();
            for item in items {
                match reported(&item["type"])? {
                    "userMessage" => {
                        let content = &item["content"];
                        let parts = content
                            .as_array()
                            .filter(|c| !c.is_empty())
                            .ok_or_else(|| lost("missing Codex user message"))?;
                        for part in parts {
                            if reported(&part["type"])? == "text" {
                                self.last_inputs.push(reported(&part["text"])?.to_owned());
                            }
                        }
                        messages.push(("userMessage", content));
                    }
                    "agentMessage" => {
                        if messages.is_empty() {
                            return Err(lost("Codex answer precedes user message"));
                        }
                        self.last_answers.push(reported(&item["text"])?.to_owned());
                        messages.push(("agentMessage", &item["text"]));
                    }
                    _ => {}
                }
            }
            if status == "interrupted" {
                self.interrupted.push(id.to_owned());
            }
            if messages.is_empty() || (status == "completed" && self.last_answers.is_empty()) {
                return Err(lost("incomplete Codex conversation"));
            }
            // JSON framing distinguishes message boundaries, roles and order,
            // including multiple segments with arbitrary escaped newlines.
            self.prefix = self.digest.clone();
            serde_json::to_writer(&mut self.digest, &(id, status, messages))
                .map_err(|_| lost("cannot hash Codex messages"))?;
            self.digest.update(b"\n");
            self.ids.push(id.to_owned());
        }
        Ok(())
    }

    fn verify(self, check: &StrictCheck) -> Result<History, Failure> {
        // Only a locally witnessed terminal can authorize a retained interruption.
        // On reopen verify_commitment or verify_append checks the exact ordered list.
        if !check.reopen && !self.interrupted.is_empty() {
            return Err(lost("cannot import interrupted Codex history"));
        }
        if let Some((count, last)) = &check.history {
            let count = usize::try_from(*count).map_err(|_| lost("invalid Codex turn count"))?;
            if count == 0
                || self.ids.get(count - 1) != Some(last)
                || (!check.reopen && self.ids.len() != count)
            {
                return Err(lost("Codex source turn count or last turn ID mismatch"));
            }
        }
        Ok(self)
    }
}

pub(super) async fn history(
    server: &Server,
    result: &Value,
    check: &StrictCheck,
) -> Result<History, Failure> {
    let thread = &result["thread"];
    let mut history = History::default();
    match thread.get("historyMode") {
        mode if mode.is_none_or(|m| m == "legacy") => {
            if !result["nextCursor"].is_null() || !thread["nextCursor"].is_null() {
                return Err(lost("truncated Codex history"));
            }
            history.extend(&thread["turns"])?;
        }
        Some(mode) if mode == "paginated" => {
            let mut params = json!({"threadId":thread["id"], "itemsView":"full", "sortDirection":"asc", "limit":100});
            let mut cursors = HashSet::new();
            loop {
                let page = server.call("thread/turns/list", params.clone()).await?;
                history.extend(&page["data"])?;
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

fn hex(hash: &Sha256) -> String {
    format!("{:x}", hash.clone().finalize())
}

fn snapshot(m: &Metadata) -> (u64, u64, u64, i64, i64) {
    (m.dev(), m.ino(), m.len(), m.mtime(), m.mtime_nsec())
}

// Codex may append metadata on resume. Always re-hash the entire committed
// prefix. Advance the byte boundary only when committing a completed turn.
pub(super) async fn rollout(
    path: &Path,
    previous: Option<&HistoryCommitment>,
    deferred: bool,
    thread: &str,
    appended: Option<Observed>,
) -> Result<(u64, String), Failure> {
    let path = path.to_owned();
    let thread = thread.to_owned();
    let previous = previous.cloned();
    tokio::task::spawn_blocking(move || {
        let invalid = || lost("cannot verify the Codex rollout checkpoint");
        let mut hash = Sha256::new();
        let before = match path.symlink_metadata() {
            Ok(meta) if meta.is_file() => meta,
            Err(e)
                if deferred
                    && e.kind() == std::io::ErrorKind::NotFound
                    && previous
                        .as_ref()
                        .is_none_or(|p| p.rollout_bytes == 0 && p.rollout_sha256 == hex(&hash)) =>
            {
                return Ok((0, hex(&hash)));
            }
            _ => return Err(invalid()),
        };
        if path.canonicalize().map_err(|_| invalid())? != path {
            return Err(invalid());
        }
        let mut file = File::open(&path).map_err(|_| invalid())?;
        if snapshot(&before) != snapshot(&file.metadata().map_err(|_| invalid())?) {
            return Err(invalid());
        }
        let boundary = previous.as_ref().map_or(0, |p| p.rollout_bytes);
        if boundary > before.len() {
            return Err(invalid());
        }
        let copy = |file: &mut File, bytes: u64, hash: &mut Sha256| {
            if std::io::copy(&mut file.take(bytes), hash).map_err(|_| invalid())? != bytes {
                return Err(invalid());
            }
            Ok(())
        };
        copy(&mut file, boundary, &mut hash)?;
        if let Some(previous) = previous {
            if previous.rollout_sha256 != hex(&hash) {
                return Err(invalid());
            }
            let mut reader = BufReader::new(file.take(before.len() - boundary));
            let mut started = false;
            let mut completed = false;
            let mut inputs = Vec::new();
            let mut answers = Vec::new();
            let mut line = Vec::new();
            loop {
                line.clear();
                let n = reader
                    .by_ref()
                    .take(64 * 1024 * 1024)
                    .read_until(b'\n', &mut line)
                    .map_err(|_| invalid())?;
                if n == 0 {
                    break;
                }
                if !line.ends_with(b"\n") {
                    return Err(invalid());
                }
                hash.update(&line);
                let row: Value = serde_json::from_slice(&line).map_err(|_| invalid())?;
                let event = &row["payload"];
                if row["type"] == "event_msg"
                    && event["type"] == "thread_settings_applied"
                    && event["thread_id"] == thread
                {
                    continue;
                }
                let turn = appended.as_ref().ok_or_else(invalid)?;
                if row["type"] == "session_meta"
                    && previous.rollout_bytes == 0
                    && !started
                    && event["id"] == thread
                {
                    continue;
                }
                if row["type"] == "event_msg" {
                    match reported(&event["type"])? {
                        "task_started" if !started && event["turn_id"] == turn.id => started = true,
                        "task_complete" | "turn_aborted"
                            if started
                                && !completed
                                && event["turn_id"] == turn.id
                                && matches!(
                                    (event["type"].as_str(), turn.terminal),
                                    (Some("task_complete"), Some(TurnStatus::Completed))
                                        | (Some("turn_aborted"), Some(TurnStatus::Interrupted))
                                ) =>
                        {
                            if turn.terminal == Some(TurnStatus::Interrupted)
                                && event["reason"] != "interrupted"
                            {
                                return Err(invalid());
                            }
                            completed = true
                        }
                        "task_started" | "task_complete" | "turn_aborted" => return Err(invalid()),
                        "user_message" if started && !completed => {
                            inputs.push(reported(&event["message"])?.to_owned())
                        }
                        "agent_message" if started && !completed => {
                            answers.push(reported(&event["message"])?.to_owned())
                        }
                        "user_message" | "agent_message" => return Err(invalid()),
                        _ => {}
                    }
                } else if !started || completed {
                    return Err(invalid());
                }
            }
            if appended.is_some_and(|t| !completed || inputs != t.inputs || answers != t.answers) {
                return Err(invalid());
            }
        } else {
            copy(&mut file, before.len(), &mut hash)?;
        }
        if snapshot(&before) != snapshot(&path.symlink_metadata().map_err(|_| invalid())?) {
            return Err(invalid());
        }
        Ok((before.len(), hex(&hash)))
    })
    .await
    .map_err(|_| lost("Codex rollout verification failed"))?
}

// The start reply can arrive before or after streamed notifications. Bind
// both to the same turn before allowing the checkpoint to advance.
#[derive(Default)]
pub(super) struct Observed {
    id: String,
    inputs: Vec<String>,
    answers: Vec<String>,
    terminal: Option<TurnStatus>,
    invalid: bool,
    awaiting_steer: bool,
}
impl Observed {
    pub(super) fn verify_terminal(&self, status: TurnStatus) -> Result<(), Failure> {
        if self.invalid || self.awaiting_steer || self.terminal != Some(status) {
            return Err(lost("Codex terminal does not match the active turn"));
        }
        Ok(())
    }

    pub(super) fn verify_active(&self, id: &str) -> Result<(), Failure> {
        if self.invalid
            || self.awaiting_steer
            || self.terminal.is_some()
            || self.id.is_empty()
            || self.id != id
        {
            return Err(lost("no matching active Codex turn"));
        }
        Ok(())
    }

    pub(super) fn steering(&mut self, id: &str) -> Result<(), Failure> {
        self.verify_active(id)?;
        // A transport failure or dropped future leaves the outcome uncertain.
        self.awaiting_steer = true;
        Ok(())
    }

    pub(super) fn steered(
        &mut self,
        expected: &str,
        reply: &Value,
        text: &str,
    ) -> Result<(), Failure> {
        // The terminal can legitimately arrive before the steer response.
        // A mismatched acknowledgement leaves the send uncertain.
        if self.invalid
            || !self.awaiting_steer
            || self.id != expected
            || reply["turnId"] != expected
        {
            self.invalid = true;
            return Err(lost("Codex did not confirm steering the active turn"));
        }
        self.awaiting_steer = false;
        self.input(text);
        Ok(())
    }

    pub(super) fn started(&mut self, id: &str) {
        if self.id.is_empty() {
            self.id = id.to_owned();
        }
        self.invalid |= self.id != id || id.is_empty();
    }
    pub(super) fn input(&mut self, text: &str) {
        self.inputs.push(text.to_owned());
    }
    pub(super) fn notification(&mut self, method: &str, p: &Value) {
        match method {
            "turn/started" => {
                self.started(p["turn"]["id"].as_str().unwrap_or_default());
                self.invalid |= self.terminal.is_some();
            }
            "item/completed" if p["item"]["type"] == "agentMessage" => {
                self.started(p["turnId"].as_str().unwrap_or_default());
                self.invalid |= self.terminal.is_some();
                self.answers
                    .push(p["item"]["text"].as_str().unwrap_or_default().to_owned());
            }
            "turn/completed" => {
                self.started(p["turn"]["id"].as_str().unwrap_or_default());
                self.invalid |= self.terminal.is_some();
                self.terminal = match p["turn"]["status"].as_str() {
                    Some("completed") => Some(TurnStatus::Completed),
                    Some("interrupted") => Some(TurnStatus::Interrupted),
                    _ => {
                        self.invalid = true;
                        None
                    }
                };
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_witnessed_interruptions_can_extend_a_checkpoint() {
        let empty = History::default().commitment((0, hex(&Sha256::new())));
        let mut observed = Observed::default();
        observed.input("hello");
        observed.started("turn");
        observed.notification(
            "turn/completed",
            &json!({"turn":{"id":"turn","status":"interrupted"}}),
        );
        assert!(observed.verify_terminal(TurnStatus::Completed).is_err());
        assert!(observed.verify_active("turn").is_err());
        observed.verify_terminal(TurnStatus::Interrupted).unwrap();
        let mut h = History::default();
        h.extend(&json!([{"id":"turn","status":"interrupted","items":[
            {"type":"userMessage","content":[{"type":"text","text":"hello"}]}
        ]}]))
        .unwrap();
        h.verify_append(&empty, &observed).unwrap();
        let mut checkpoint = h.commitment((1, String::new()));
        assert_eq!(checkpoint.interrupted_turn_ids, ["turn"]);
        h.verify_commitment(&checkpoint).unwrap();
        checkpoint.interrupted_turn_ids.clear();
        assert!(h.verify_commitment(&checkpoint).is_err());
        observed.answers.push("unretained".into());
        assert!(h.verify_append(&empty, &observed).is_err());
    }

    #[test]
    fn steer_acknowledgements_must_match_the_verified_active_turn() {
        for reply in [json!({}), json!({"turnId":"other"})] {
            let mut turn = Observed::default();
            turn.started("turn");
            assert!(turn.verify_active("other").is_err());
            turn.steering("turn").unwrap();
            assert!(turn.steered("turn", &reply, "follow-up").is_err());
            assert!(turn.inputs.is_empty());
            turn.notification(
                "turn/completed",
                &json!({"turn":{"id":"turn","status":"completed"}}),
            );
            assert!(turn.verify_terminal(TurnStatus::Completed).is_err());
        }
    }

    #[test]
    fn digest_binds_roles_and_message_content_but_not_transient_item_ids() {
        let mut turns = json!([{"id":"turn","status":"completed","items":[
            {"id":"1","type":"userMessage","content":[{"type":"text","text":"hello"}]},
            {"id":"2","type":"agentMessage","text":"world"}
        ]}]);
        let hash = |turns: &Value| {
            let mut h = History::default();
            h.extend(turns).unwrap();
            hex(&h.digest)
        };
        let original = hash(&turns);
        assert_eq!(
            original,
            "5ad838b1795636446f4e33189734b48d4afb82394b537b8fd8678f0a66499b16"
        );
        turns[0]["items"][1]["id"] = json!("regenerated");
        assert_eq!(original, hash(&turns));
        turns[0]["items"][0]["content"][0]["text"] = json!("hellow");
        turns[0]["items"][1]["text"] = json!("orld");
        assert_ne!(original, hash(&turns));
    }

    #[tokio::test]
    async fn only_matching_resume_metadata_may_follow_the_committed_rollout() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("test.jsonl");
        let header = "{\"type\":\"session_meta\",\"payload\":{\"id\":\"thread\"}}\n";
        std::fs::write(&path, header).unwrap();
        let base = History::default()
            .commitment(rollout(&path, None, false, "thread", None).await.unwrap());
        let verify = || rollout(&path, Some(&base), false, "thread", None);
        for (event, ok) in [
            (
                json!({"type":"thread_settings_applied","thread_id":"thread","thread_settings":{}}),
                true,
            ),
            (
                json!({"type":"thread_settings_applied","thread_id":"other","thread_settings":{}}),
                false,
            ),
            (json!({"type":"user_message","message":"unexpected"}), false),
            (json!({"type":"task_started","turn_id":"unexpected"}), false),
        ] {
            let row = json!({"type":"event_msg","payload":event});
            std::fs::write(&path, format!("{header}{row}\n")).unwrap();
            assert_eq!(verify().await.is_ok(), ok);
        }
        std::fs::write(&path, header.replace("thread", "edited")).unwrap();
        assert!(verify().await.is_err());
    }
}
