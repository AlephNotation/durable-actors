//! The actor's last requests that wrote. Hashes of their IDs commit with their writes, so they
//! reach every later host with its state, and a retry of any of them is answered without running
//! it again. A hash rather than the ID keeps the page each commit rewrites small.
use crate::payload::JsonText;
use anyhow::Result;
use rusqlite::Connection;
use std::collections::VecDeque;

const WINDOW: usize = 256;
const MAX_KEPT_RESULT: usize = 64 << 10;
const MAX_KEPT_BYTES: usize = 1 << 20;
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS __terse_recent_requests (hash INTEGER NOT NULL)";

/// The hashes the table holds, oldest first, so a call is checked without reading the database.
#[derive(Default)]
pub(super) struct RecentRequests(VecDeque<i64>);

impl RecentRequests {
    pub(super) fn load(connection: &Connection) -> Result<Self> {
        let exists: bool = connection.query_row(
            "SELECT count(*) > 0 FROM sqlite_schema WHERE name = '__terse_recent_requests'",
            [],
            |row| row.get(0),
        )?;
        if !exists {
            return Ok(Self::default());
        }
        let mut statement = connection
            .prepare("SELECT hash FROM __terse_recent_requests ORDER BY rowid DESC LIMIT ?1")?;
        let mut ids = statement
            .query_map([WINDOW as i64], |row| row.get(0))?
            .collect::<rusqlite::Result<VecDeque<_>>>()?;
        ids.make_contiguous().reverse();
        Ok(Self(ids))
    }

    pub(super) fn contains(&self, request_id: &str) -> bool {
        let hash = hash(request_id);
        self.0.contains(&hash)
    }

    pub(super) fn push(&mut self, request_id: &str) {
        self.0.push_back(hash(request_id));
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
        "INSERT INTO __terse_recent_requests (hash) VALUES (?1)",
        [hash(request_id)],
    )?;
    connection.execute(
        "DELETE FROM __terse_recent_requests
            WHERE rowid <= (SELECT max(rowid) FROM __terse_recent_requests) - ?1",
        [WINDOW as i64],
    )?;
    Ok(())
}

fn hash(request_id: &str) -> i64 {
    xxhash_rust::xxh3::xxh3_64(request_id.as_bytes()) as i64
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
