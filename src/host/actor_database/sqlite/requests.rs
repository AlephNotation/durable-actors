//! The actor's last requests that wrote, kept in its database so they reach every later host with
//! its state, and a retry of any of them is answered without running it again.
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension};
use std::collections::VecDeque;

const WINDOW: usize = 256;
pub(super) const MAX_KEPT_RESULT: usize = 64 << 10;
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS __terse_requests
    (seq INTEGER PRIMARY KEY, request_id TEXT NOT NULL, result TEXT)";

/// The request IDs the table holds, oldest first, so a call is checked without reading the database.
pub(super) struct RecentRequests(VecDeque<String>);

impl RecentRequests {
    pub(super) fn load(connection: &Connection) -> Result<Self> {
        let exists: bool = connection.query_row(
            "SELECT count(*) > 0 FROM sqlite_schema WHERE name = '__terse_requests'",
            [],
            |row| row.get(0),
        )?;
        if !exists {
            return Ok(Self(VecDeque::new()));
        }
        let mut statement =
            connection.prepare("SELECT request_id FROM __terse_requests ORDER BY seq")?;
        let ids = statement
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self(ids))
    }

    pub(super) fn contains(&self, request_id: &str) -> bool {
        self.0.iter().any(|id| id == request_id)
    }

    pub(super) fn push(&mut self, request_id: &str) {
        self.0.retain(|id| id != request_id);
        self.0.push_back(request_id.to_owned());
        if self.0.len() > WINDOW {
            self.0.pop_front();
        }
    }
}

/// Commits `request_id` as the newest entry, with its result when given, and drops the oldest
/// beyond the window.
pub(super) fn record(
    connection: &mut Connection,
    request_id: &str,
    result: Option<&str>,
) -> rusqlite::Result<()> {
    let transaction = connection.transaction()?;
    transaction.execute_batch(SCHEMA)?;
    transaction.execute(
        "DELETE FROM __terse_requests WHERE request_id = ?1",
        [request_id],
    )?;
    transaction.execute(
        "INSERT INTO __terse_requests (request_id, result) VALUES (?1, ?2)",
        (request_id, result),
    )?;
    transaction.execute(
        "DELETE FROM __terse_requests WHERE seq <
            (SELECT seq FROM __terse_requests ORDER BY seq DESC LIMIT 1 OFFSET ?1)",
        [WINDOW as i64 - 1],
    )?;
    transaction.commit()
}

/// The kept result of `request_id`, or `None` when it ran without one being kept.
pub(super) fn result(connection: &Connection, request_id: &str) -> Result<Option<String>> {
    Ok(connection
        .query_row(
            "SELECT result FROM __terse_requests WHERE request_id = ?1 ORDER BY seq DESC LIMIT 1",
            [request_id],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten())
}
