//! A migration ID is single-use, even if cancellation beats the original request.
//! SQLite orders cancellation against publication. A pending operation can become
//! terminal only when its worker and any private Codex writer have both exited.
use super::*;
use auriga_store::ImportRecord;
use rustix::process::{Pid, test_kill_process};
use std::fs::File;
use std::os::unix::fs::{FileExt, OpenOptionsExt};

fn validate_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(CoreError::InvalidParams("invalid migration_id".into()));
    }
    Ok(())
}

fn guard_error(e: std::io::Error) -> CoreError {
    CoreError::InvalidState(format!("cannot verify import worker: {e}"))
}

// Before any thread RPC the driver syncs its PID to the locked file. A crash
// releases the worker lock but need not immediately terminate the app-server.
// PID reuse and permission errors keep the operation fenced conservatively.
fn quiescent(file: &File) -> bool {
    let mut bytes = [0; 4];
    match file.read_at(&mut bytes, 0) {
        Ok(0) => true,
        Ok(4) if i32::from_be_bytes(bytes) > 0 => Pid::from_raw(i32::from_be_bytes(bytes))
            .is_some_and(|pid| test_kill_process(pid) == Err(rustix::io::Errno::SRCH)),
        _ => false,
    }
}

impl Inner {
    fn import_guard(&self, id: &str, create: bool) -> Result<Option<Arc<File>>> {
        validate_id(id)?;
        // Hex is injective even on case-insensitive volumes. Split long names
        // so that no component of the path exceeds NAME_MAX.
        use std::fmt::Write;
        let mut key = String::new();
        for b in id.bytes() {
            write!(key, "{b:02x}").unwrap();
        }
        let (prefix, rest) = key.split_at(4.min(key.len()));
        let dir = self.cfg.data_dir.join("imports").join(prefix);
        if create {
            std::fs::create_dir_all(&dir).map_err(guard_error)?;
        }
        let file = File::options()
            .read(true)
            .write(true)
            .mode(0o600)
            .create(create)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
            .open(dir.join(format!("g{rest}")))
            .map_err(guard_error)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Arc::new(file))),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(e)) => Err(guard_error(e)),
        }
    }

    pub(super) fn previous_writer(&self, session: &SessionId) -> Result<Option<Arc<File>>> {
        let Some(id) = self.store().migration_for_session(session)? else {
            return Ok(None);
        };
        let guard = self
            .import_guard(&id, false)?
            .filter(|g| quiescent(g))
            .ok_or_else(|| {
                CoreError::InvalidState("previous import writer may still be running".into())
            })?;
        Ok(Some(guard))
    }

    fn decision(&self, id: &str, mut row: ImportRecord) -> Result<ImportResult> {
        if row.status == ImportStatus::Pending
            && let Some(guard) = self.import_guard(id, false)?
            && quiescent(&guard)
        {
            // No future worker can claim an existing operation. The conditional
            // update also handles a commit between the read and lock acquisition.
            row = self.store().finish_import(id)?;
        }
        Ok(ImportResult {
            migration_id: id.into(),
            status: row.status,
            session: row.session.map(|sid| self.info(&sid)).transpose()?,
        })
    }
}

impl SessionManager {
    pub fn import_status(&self, id: &str) -> Result<ImportResult> {
        validate_id(id)?;
        let row = self.inner.store().import_record(id)?;
        self.inner.decision(id, row)
    }

    pub fn cancel_import(&self, id: &str) -> Result<ImportResult> {
        validate_id(id)?;
        let row = self.inner.store().cancel_import(id)?;
        self.inner.decision(id, row)
    }

    pub async fn import_session(&self, mut p: SessionImportParams) -> Result<SessionCreateResult> {
        let label = p.labels.get("migration");
        let Some(id) = p.migration_id.clone().or_else(|| label.cloned()) else {
            return self.import_once(p, None).await;
        };
        validate_id(&id)?;
        if label.is_some_and(|l| l != &id) {
            return Err(CoreError::InvalidParams(
                "migration_id and labels.migration disagree".into(),
            ));
        }
        p.migration_id = Some(id.clone());
        p.labels.insert("migration".into(), id.clone());
        // The typed request has deterministic field order and sorted label keys.
        let binding =
            serde_json::to_string(&p).map_err(|e| CoreError::InvalidParams(e.to_string()))?;
        let inner = &self.inner;
        let row = inner.store().import_record(&id)?;
        if row.status != ImportStatus::Missing {
            return self.replay_import(row, &binding);
        }
        let Some(guard) = inner.import_guard(&id, true)? else {
            let row = inner.store().import_record(&id)?;
            return self.replay_import(row, &binding);
        };
        if !inner.store().begin_import(&id, &binding)? {
            let row = inner.store().import_record(&id)?;
            return self.replay_import(row, &binding);
        }
        let result = self.import_once(p, Some((&id, guard.clone()))).await;
        if result.is_err() && quiescent(&guard) {
            inner.store().finish_import(&id)?;
        }
        result
    }

    fn replay_import(&self, row: ImportRecord, binding: &str) -> Result<SessionCreateResult> {
        if row.request.as_deref().is_some_and(|r| r != binding) {
            return Err(CoreError::InvalidState(
                "migration_id already bound to a different request".into(),
            ));
        }
        if let Some(session) = row.session {
            return Ok(SessionCreateResult {
                session: self.inner.info(&session)?,
                turn: None,
                missing: Vec::new(),
            });
        }
        Err(CoreError::InvalidState(
            match row.status {
                ImportStatus::Cancelled => "migration cancelled",
                ImportStatus::Failed => "migration failed",
                _ => "migration pending",
            }
            .into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};

    #[tokio::test]
    async fn restart_waits_for_an_orphan_before_settling_a_pending_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = ManagerConfig::new(dir.path().join("data"));
        cfg.path = Some("/nonexistent".into());
        cfg.base_env = Some(vec![]);
        let m = SessionManager::start(cfg.clone(), vec![]).await.unwrap();
        // Simulate the abrupt loss of a worker after recording its child's
        // identity. The test owns this inert child and controls when it exits.
        let mut child = Command::new("/bin/cat")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let id = "abandoned";
        let lease = m.inner.import_guard(id, true).unwrap().unwrap();
        assert!(m.inner.store().begin_import(id, "test").unwrap());
        lease.write_all_at(&child.id().to_be_bytes(), 0).unwrap();
        lease.sync_all().unwrap();
        drop(lease);
        drop(m);
        let restarted = SessionManager::start(cfg, vec![]).await.unwrap();
        let status = restarted.cancel_import(id);
        let pending = restarted.import_status(id);
        drop(child.stdin.take());
        assert!(child.wait().unwrap().success());
        assert_eq!(status.unwrap().status, ImportStatus::Pending);
        assert_eq!(pending.unwrap().status, ImportStatus::Pending);
        assert_eq!(
            restarted.import_status(id).unwrap().status,
            ImportStatus::Cancelled
        );
        assert!(!restarted.inner.store().begin_import(id, "test").unwrap());
    }
}
