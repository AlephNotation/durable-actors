//! The actor's last requests that wrote. Their IDs commit with their writes, so they reach every
//! later host with its state, and a retry of any of them is answered without running it again.
use crate::payload::JsonText;
use anyhow::Result;
use rusqlite::Connection;
use std::collections::VecDeque;

const WINDOW: usize = 256;
const MAX_KEPT_RESULT: usize = 64 << 10;
const MAX_KEPT_BYTES: usize = 1 << 20;
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS __terse_requests (seq INTEGER PRIMARY KEY, request_id TEXT NOT NULL)";

/// The request IDs the table holds, oldest first, so a call is checked without reading the database.
#[derive(Default)]
pub(super) struct RecentRequests(VecDeque<String>);

impl RecentRequests {
    pub(super) fn load(connection: &Connection) -> Result<Self> {
        let exists: bool = connection.query_row(
            "SELECT count(*) > 0 FROM sqlite_schema WHERE name = '__terse_requests'",
            [],
            |row| row.get(0),
        )?;
        if !exists {
            return Ok(Self::default());
        }
        let mut statement = connection
            .prepare("SELECT request_id FROM __terse_requests ORDER BY seq DESC LIMIT ?1")?;
        let mut ids = statement
            .query_map([WINDOW as i64], |row| row.get(0))?
            .collect::<rusqlite::Result<VecDeque<_>>>()?;
        ids.make_contiguous().reverse();
        Ok(Self(ids))
    }

    pub(super) fn contains(&self, request_id: &str) -> bool {
        self.0.iter().any(|id| id == request_id)
    }

    pub(super) fn push(&mut self, request_id: String) {
        self.0.push_back(request_id);
        if self.0.len() > WINDOW {
            self.0.pop_front();
        }
    }
}

/// Adds `request_id` to the open transaction as the newest entry and drops the oldest beyond the
/// window.
pub(super) fn record(connection: &Connection, request_id: &str) -> rusqlite::Result<()> {
    connection.execute_batch(SCHEMA)?;
    connection.execute(
        "INSERT INTO __terse_requests (request_id) VALUES (?1)",
        [request_id],
    )?;
    connection.execute(
        "DELETE FROM __terse_requests WHERE seq <= (SELECT max(seq) FROM __terse_requests) - ?1",
        [WINDOW as i64],
    )?;
    Ok(())
}

/// Results of this host's recent requests, newest last, within a memory budget. A host that
/// restores the actor has only its head's result, which its state carries.
#[derive(Default)]
pub(crate) struct KeptResults {
    results: VecDeque<(String, JsonText)>,
    bytes: usize,
}

impl KeptResults {
    pub(crate) fn keep(&mut self, request_id: &str, result: &JsonText) {
        if result.get().len() > MAX_KEPT_RESULT {
            return;
        }
        self.bytes += result.get().len();
        self.results
            .push_back((request_id.to_owned(), result.clone()));
        while self.bytes > MAX_KEPT_BYTES || self.results.len() > WINDOW {
            let Some((_, oldest)) = self.results.pop_front() else {
                break;
            };
            self.bytes -= oldest.get().len();
        }
    }

    pub(crate) fn get(&self, request_id: &str) -> Option<&JsonText> {
        self.results
            .iter()
            .rev()
            .find(|(id, _)| id == request_id)
            .map(|(_, result)| result)
    }
}
