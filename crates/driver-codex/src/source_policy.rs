//! Check the persisted source policy before resuming. Read one JSONL record at a
//! time and never include transcript contents or parsing errors in diagnostics.
use auriga_protocol::{Failure, FailureClass};
use serde::{
    Deserialize, Deserializer,
    de::{IgnoredAny, MapAccess, Visitor, value::MapAccessDeserializer},
};
use std::fs::{File, Metadata};
use std::io::{BufRead, BufReader, Read};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

// Large embedded images can make individual records substantial. A missing
// newline must not allow one damaged record to consume the entire rollout.
const MAX_RECORD: u64 = 64 * 1024 * 1024;

fn invalid() -> Failure {
    Failure::new(
        FailureClass::ResumeLost,
        "cannot verify Codex rollout identity and read-only policy",
    )
}

// Serde structs normally accept positional arrays as well as objects. Only
// named JSON fields are evidence of the policy and thread identity.
fn object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<T, D::Error> {
    struct Object<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("JSON object")
        }
        fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }
    d.deserialize_map(Object(std::marker::PhantomData))
}

// Typed fields reject duplicate keys. Do not deserialize unrelated messages,
// tool results or prompts into a transcript tree.
#[derive(Deserialize)]
struct Record<T> {
    #[serde(rename = "type")]
    kind: String,
    #[serde(
        deserialize_with = "object",
        bound(deserialize = "T: Deserialize<'de>")
    )]
    payload: T,
}

#[derive(Deserialize)]
struct Session {
    id: String,
    cwd: String,
}

#[derive(Deserialize)]
struct Turn {
    turn_id: String,
}

#[derive(Deserialize)]
struct Event {
    #[serde(rename = "type")]
    kind: String,
    turn_id: Option<String>,
}

#[derive(Deserialize)]
struct Abort {
    reason: String,
}

#[derive(Deserialize)]
struct Context {
    cwd: String,
    approval_policy: String,
    #[serde(default = "user")]
    approvals_reviewer: String,
    #[serde(deserialize_with = "object")]
    sandbox_policy: Sandbox,
    // Do not let an alternate permission representation silently override
    // the legacy sandbox and approval fields.
    #[serde(
        rename = "permission_profile",
        alias = "permissionProfile",
        alias = "permissions",
        alias = "active_permission_profile",
        alias = "activePermissionProfile",
        alias = "approvalPolicy",
        alias = "approvalsReviewer",
        alias = "sandboxPolicy",
        alias = "sandbox",
        alias = "network_access",
        alias = "networkAccess",
        alias = "network_policy",
        alias = "networkPolicy",
        alias = "writable_roots",
        alias = "writableRoots",
        alias = "extra_permissions",
        alias = "extraPermissions"
    )]
    alternate_policy: Option<IgnoredAny>,
}

fn user() -> String {
    "user".into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sandbox {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    network_access: bool,
}

fn same_directory(reported: &str, cwd: &Path) -> bool {
    let path = Path::new(reported);
    path.is_absolute() && path.canonicalize().is_ok_and(|p| p == cwd)
}

fn verify_records(
    mut reader: impl BufRead,
    thread: &str,
    last_turn: &str,
    cwd: &Path,
    interrupted: bool,
) -> Result<(), Failure> {
    let mut line = Vec::new();
    let mut header = false;
    let mut current = false;
    let mut started = None;
    let mut completed = None;
    loop {
        line.clear();
        let n = reader
            .by_ref()
            .take(MAX_RECORD + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| invalid())?;
        if n == 0 {
            break;
        }
        if n as u64 > MAX_RECORD || line.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
            return Err(invalid());
        }
        let record: Record<IgnoredAny> = serde_json::from_slice(&line).map_err(|_| invalid())?;
        match record.kind.as_str() {
            "session_meta" if !header => {
                let meta: Record<Session> = serde_json::from_slice(&line).map_err(|_| invalid())?;
                if meta.payload.id != thread || !same_directory(&meta.payload.cwd, cwd) {
                    return Err(invalid());
                }
                header = true;
            }
            "session_meta" => return Err(invalid()),
            _ if !header => return Err(invalid()),
            "turn_context" => {
                // The expected turn must be unique and the latest context.
                if current {
                    return Err(invalid());
                }
                let turn: Record<Turn> = serde_json::from_slice(&line).map_err(|_| invalid())?;
                if turn.payload.turn_id != last_turn {
                    continue;
                }
                let ctx: Record<Context> = serde_json::from_slice(&line).map_err(|_| invalid())?;
                let ctx = ctx.payload;
                if !same_directory(&ctx.cwd, cwd)
                    || ctx.approval_policy != "on-request"
                    || ctx.approvals_reviewer != "user"
                    || ctx.sandbox_policy.kind != "read-only"
                    || ctx.sandbox_policy.network_access
                    || ctx.alternate_policy.is_some()
                {
                    return Err(invalid());
                }
                current = true;
            }
            "event_msg" => {
                let event: Record<Event> = serde_json::from_slice(&line).map_err(|_| invalid())?;
                let matching = event.payload.turn_id.as_deref() == Some(last_turn);
                match event.payload.kind.as_str() {
                    "task_started" if !current && started != Some(true) => started = Some(matching),
                    "task_started" => return Err(invalid()),
                    "task_complete" | "turn_aborted"
                        if !current && !matching && started != Some(true) =>
                    {
                        completed = Some(false);
                    }
                    "task_complete" | "turn_aborted"
                        if current
                            && matching
                            && completed != Some(true)
                            && (event.payload.kind == "turn_aborted") == interrupted =>
                    {
                        if interrupted {
                            let abort: Record<Abort> =
                                serde_json::from_slice(&line).map_err(|_| invalid())?;
                            if abort.payload.reason != "interrupted" {
                                return Err(invalid());
                            }
                        }
                        completed = Some(true);
                    }
                    "task_complete" | "turn_aborted" => return Err(invalid()),
                    _ => {}
                }
            }
            _ => {}
        }
    }
    // Legacy completed source contexts may omit lifecycle records. An
    // interruption always requires both matching persisted boundaries.
    let valid_markers = if interrupted {
        started == Some(true) && completed == Some(true)
    } else {
        started != Some(false) && completed != Some(false)
    };
    if current && valid_markers {
        Ok(())
    } else {
        Err(invalid())
    }
}

fn snapshot(m: &Metadata) -> (u64, u64, u64, i64, i64) {
    (m.dev(), m.ino(), m.len(), m.mtime(), m.mtime_nsec())
}

pub(super) async fn verify_rollout(
    path: &Path,
    thread: &str,
    last_turn: &str,
    cwd: &Path,
    interrupted: bool,
) -> Result<(), Failure> {
    let (path, thread, last_turn, cwd) = (
        path.to_owned(),
        thread.to_owned(),
        last_turn.to_owned(),
        cwd.to_owned(),
    );
    tokio::task::spawn_blocking(move || {
        if thread.trim().is_empty()
            || last_turn.trim().is_empty()
            || !cwd.is_absolute()
            || !cwd.is_dir()
            || !path.is_absolute()
            || path.extension().is_none_or(|e| e != "jsonl")
            || path.canonicalize().map_err(|_| invalid())? != path
        {
            return Err(invalid());
        }
        let cwd = cwd.canonicalize().map_err(|_| invalid())?;
        let before = path.symlink_metadata().map_err(|_| invalid())?;
        if !before.is_file() {
            return Err(invalid());
        }
        let file = File::open(&path).map_err(|_| invalid())?;
        if snapshot(&file.metadata().map_err(|_| invalid())?) != snapshot(&before) {
            return Err(invalid());
        }
        verify_records(
            BufReader::new(file.take(before.len())),
            &thread,
            &last_turn,
            &cwd,
            interrupted,
        )?;
        let after = path.symlink_metadata().map_err(|_| invalid())?;
        if snapshot(&before) != snapshot(&after)
            || path.canonicalize().map_err(|_| invalid())? != path
        {
            return Err(invalid());
        }
        Ok(())
    })
    .await
    .map_err(|_| invalid())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn records(cwd: &Path) -> Vec<Value> {
        vec![
            json!({"type":"session_meta","payload":{"id":"thread","cwd":cwd}}),
            json!({"type":"turn_context","payload":{"turn_id":"old","approval_policy":"never"}}),
            json!({"type":"event_msg","payload":{"type":"task_started","turn_id":"last"}}),
            json!({"type":"turn_context","payload":{"turn_id":"last","cwd":cwd,"model":"example",
                "approval_policy":"on-request","sandbox_policy":{"type":"read-only"}}}),
            json!({"type":"response_item","payload":{"type":"message","content":[]}}),
            json!({"type":"event_msg","payload":{"type":"task_complete","turn_id":"last"}}),
        ]
    }

    fn lines(records: &[Value]) -> String {
        records.iter().map(|v| format!("{v}\n")).collect()
    }

    #[tokio::test]
    async fn accepts_only_verified_file_and_matching_latest_policy() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let path = cwd.join("rollout-test.jsonl");
        let mut data = records(&cwd);
        std::fs::write(&path, lines(&data)).unwrap();
        verify_rollout(&path, "thread", "last", &cwd, false)
            .await
            .unwrap();
        assert!(
            verify_rollout(&path, "other", "last", &cwd, false)
                .await
                .is_err()
        );
        assert!(
            verify_rollout(&path, "thread", "old", &cwd, false)
                .await
                .is_err()
        );
        let link = cwd.join("rollout-link.jsonl");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(
            verify_rollout(&link, "thread", "last", &cwd, false)
                .await
                .is_err()
        );
        data[3]["payload"]["sandbox_policy"]["network_access"] = json!(false);
        data[3]["payload"]["approvals_reviewer"] = json!("user");
        std::fs::write(&path, lines(&[data[0].clone(), data[3].clone()])).unwrap();
        verify_rollout(&path, "thread", "last", &cwd, false)
            .await
            .unwrap();
    }

    #[test]
    fn interruption_requires_a_matching_start_context_and_abort() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let mut data = records(&cwd);
        let verify = |data: &[Value], interrupted| {
            verify_records(lines(data).as_bytes(), "thread", "last", &cwd, interrupted)
        };
        assert!(verify(&data, true).is_err());
        data[5]["payload"]["type"] = json!("turn_aborted");
        assert!(verify(&data, true).is_err());
        data[5]["payload"]["reason"] = json!("superseded");
        assert!(verify(&data, true).is_err());
        data[5]["payload"]["reason"] = json!("interrupted");
        assert!(verify(&data, true).is_ok());
        assert!(verify(&data, false).is_err());
        assert!(verify(&data[..5], true).is_err());
        for i in [2, 5] {
            let mut broken = data.clone();
            broken[i]["payload"]["turn_id"] = json!("different");
            assert!(verify(&broken, true).is_err());
            broken.remove(i);
            assert!(verify(&broken, true).is_err());
        }
    }

    #[test]
    fn rejects_inconsistent_or_unsafe_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let original = records(&cwd);
        for (index, field, value) in [
            (0, "cwd", json!("/")),
            (2, "turn_id", json!("old")),
            (3, "turn_id", json!("other")),
            (3, "cwd", json!("/")),
            (3, "approval_policy", json!("never")),
            (3, "sandbox_policy", json!(["read-only", false])),
            (3, "approvals_reviewer", json!("guardian_subagent")),
            (3, "permission_profile", json!({"id":"example"})),
            (3, "sandbox_policy", json!({"type":"workspace-write"})),
            (
                3,
                "sandbox_policy",
                json!({"type":"read-only","network_access":true}),
            ),
            (
                3,
                "sandbox_policy",
                json!({"type":"read-only","networkAccess":true}),
            ),
            (
                3,
                "sandbox_policy",
                json!({"type":"read-only","network_access":null}),
            ),
            (5, "turn_id", json!("other")),
        ] {
            let mut data = original.clone();
            data[index]["payload"][field] = value;
            assert!(
                verify_records(lines(&data).as_bytes(), "thread", "last", &cwd, false).is_err(),
                "{index} {field}"
            );
        }
        for index in [2, 5] {
            let mut data = original.clone();
            data[index]["payload"]
                .as_object_mut()
                .unwrap()
                .remove("turn_id");
            assert!(
                verify_records(lines(&data).as_bytes(), "thread", "last", &cwd, false).is_err()
            );
        }
        let full = lines(&original);
        for malformed in [
            full.replace(
                "\"type\":\"read-only\"",
                "\"type\":\"workspace-write\",\"type\":\"read-only\"",
            ),
            lines(&original[1..]),
            lines(&original[..3]),
            format!("{full}{}", original[0]),
            format!("{full}{}", original[1]),
            format!("{full}{}", original[3]),
            format!("{full}{{"),
            full.replace(
                "\"approval_policy\":\"on-request\"",
                "\"approval_policy\":\"never\",\"approval_policy\":\"on-request\"",
            ),
        ] {
            assert!(verify_records(malformed.as_bytes(), "thread", "last", &cwd, false).is_err());
        }
    }
}
