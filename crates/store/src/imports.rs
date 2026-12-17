//! Durable import decisions. An operation id is single-use, including cancellation before
//! receipt of the import request. Only the worker can attest to quiescence after it starts.

use crate::{Result, Store};
use auriga_protocol::rpc::ImportStatus;
use auriga_protocol::{SessionId, SessionInfo};
use rusqlite::{Connection, OptionalExtension, params};

#[derive(Debug, Clone, PartialEq)]
pub struct ImportRecord {
    pub status: ImportStatus,
    pub request: Option<String>,
    pub session: Option<SessionId>,
    pub cancel_requested: bool,
}

impl Store {
    // The caller serializes this connection. Flush these infrequent ownership decisions to
    // the WAL before acknowledging them, without imposing FULL sync on every streamed event.
    pub(super) fn import_write<T>(&self, write: impl FnOnce() -> Result<T>) -> Result<T> {
        struct Restore<'a>(&'a Connection);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                // A failed reset leaves the stronger setting. Never report a committed
                // ownership transfer as failed because of a subsequent pragma.
                let _ = self.0.pragma_update(None, "synchronous", "NORMAL");
            }
        }
        self.conn.pragma_update(None, "synchronous", "FULL")?;
        let _restore = Restore(&self.conn);
        let tx = self.conn.unchecked_transaction()?;
        let result = write()?;
        tx.commit()?;
        Ok(result)
    }

    pub fn import_record(&self, id: &str) -> Result<ImportRecord> {
        let record = self.conn.query_row(
            "SELECT status, request, session_id, cancel_requested FROM import_operations WHERE id = ?1",
            [id],
            |r| {
                let status = match r.get::<_, String>(0)?.as_str() {
                    "pending" => ImportStatus::Pending,
                    "cancelled" => ImportStatus::Cancelled,
                    "failed" => ImportStatus::Failed,
                    "committed" => ImportStatus::Committed,
                    _ => return Err(rusqlite::Error::InvalidQuery),
                };
                Ok(ImportRecord {
                    status,
                    request: r.get(1)?,
                    session: r.get::<_, Option<String>>(2)?.map(SessionId),
                    cancel_requested: r.get(3)?,
                })
            },
        ).optional()?;
        Ok(record.unwrap_or(ImportRecord {
            status: ImportStatus::Missing,
            request: None,
            session: None,
            cancel_requested: false,
        }))
    }

    /// Only committed imports have a session ID, indexed by the UNIQUE constraint.
    pub fn migration_for_session(&self, session: &SessionId) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id FROM import_operations WHERE session_id = ?1",
                [session.as_str()],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Only the caller that inserted the row may start a worker.
    pub fn begin_import(&self, id: &str, request: &str) -> Result<bool> {
        self.import_write(|| {
            Ok(self.conn.execute(
                "INSERT INTO import_operations(id, status, request) VALUES (?1, 'pending', ?2)
                 ON CONFLICT(id) DO NOTHING",
                params![id, request],
            )? == 1)
        })
    }

    /// Missing operations get an immediate tombstone. A pending worker may still own the
    /// thread, so a cancellation request alone cannot make that operation terminal.
    pub fn cancel_import(&self, id: &str) -> Result<ImportRecord> {
        self.import_write(|| {
            self.conn.execute(
                "INSERT INTO import_operations(id, status, cancel_requested) VALUES (?1, 'cancelled', 1)
                 ON CONFLICT(id) DO UPDATE SET cancel_requested = 1 WHERE status = 'pending'",
                [id],
            )?;
            self.import_record(id)
        })
    }

    /// Call only after the worker and any native writer are quiescent.
    pub fn finish_import(&self, id: &str) -> Result<ImportRecord> {
        self.import_write(|| {
            self.conn.execute(
                "UPDATE import_operations SET status = CASE WHEN cancel_requested THEN 'cancelled' ELSE 'failed' END
                 WHERE id = ?1 AND status = 'pending'",
                [id],
            )?;
            self.import_record(id)
        })
    }

    /// The conditional write races cancellation under SQLite's writer lock. The deferred
    /// foreign key allows the session to be inserted after winning, in the same transaction.
    pub fn commit_import(&self, id: &str, info: &SessionInfo) -> Result<bool> {
        self.import_write(|| {
            if self.conn.execute(
                "UPDATE import_operations SET status = 'committed', session_id = ?2
                 WHERE id = ?1 AND status = 'pending' AND NOT cancel_requested",
                params![id, info.id.as_str()],
            )? == 0
            {
                return Ok(false);
            }
            self.insert_session(info)?;
            Ok(true)
        })
    }
}
