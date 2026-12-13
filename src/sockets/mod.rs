use crate::actor::{
    ActorKey, ActorSocketConnection, ActorSocketEffect, ActorSocketEvent, ActorSocketMessage,
    ActorSocketTagMatch,
};
use bytes::Bytes;
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, OnceLock},
};
use tokio::sync::{RwLock, mpsc};
use tokio_util::sync::CancellationToken;

pub(crate) mod browser;
pub(crate) mod operations;
pub(crate) const DEFAULT_MAX_CONNECTIONS: usize = 32768;
pub(crate) const MAX_MESSAGE_BYTES: usize = 32 * 1024 * 1024;

pub(crate) fn max_connections(
    get: &mut impl FnMut(&str) -> Option<String>,
) -> anyhow::Result<usize> {
    let value = get("DURABLE_ACTORS_SOCKET_MAX_CONNECTIONS")
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(DEFAULT_MAX_CONNECTIONS);
    anyhow::ensure!(
        (1..=DEFAULT_MAX_CONNECTIONS).contains(&value),
        "DURABLE_ACTORS_SOCKET_MAX_CONNECTIONS must be between 1 and 32768"
    );
    Ok(value)
}

const COMPRESSION_THRESHOLD_BYTES: usize = 1024;
const BUFFER_BYTES: usize = 8 * 1024;

/// Browser socket settings: permessage-deflate without context takeover, so deflate state is
/// borrowed from one pool per process while compressing instead of held by every socket.
pub(crate) fn socket_options() -> yawc::Options {
    static POOL: OnceLock<yawc::DeflatePool> = OnceLock::new();
    let pool = POOL.get_or_init(|| {
        yawc::DeflatePool::new(std::thread::available_parallelism().map_or(4, usize::from))
    });
    yawc::Options::default()
        .with_utf8()
        // yawc rejects a payload equal to its limit.
        .with_max_payload_read(MAX_MESSAGE_BYTES + 1)
        .with_read_buffer_capacity(BUFFER_BYTES)
        .with_write_buffer_capacity(BUFFER_BYTES)
        .with_low_latency_compression()
        .server_no_context_takeover()
        .client_no_context_takeover()
        .with_deflate_pool(pool.clone())
        .with_compression_threshold(COMPRESSION_THRESHOLD_BYTES)
}

#[derive(Clone)]
pub(crate) struct SocketRegistry {
    max_connections: usize,
    entries: Arc<RwLock<HashMap<ActorKey, RoomSockets>>>,
}

#[derive(Default)]
struct RoomSockets {
    connections: HashMap<String, RegisteredSocket>,
    active: usize,
    auto_response: Option<(String, String)>,
}

impl std::ops::Deref for RoomSockets {
    type Target = HashMap<String, RegisteredSocket>;
    fn deref(&self) -> &Self::Target {
        &self.connections
    }
}

impl std::ops::DerefMut for RoomSockets {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.connections
    }
}

#[derive(Clone)]
struct RegisteredSocket {
    connection: ActorSocketConnection,
    outbound: SocketSender,
    open: bool,
    state_ready: bool,
    /// A session socket's subject, its session's issue time in seconds, and its revocation.
    session: Option<(String, i64, CancellationToken)>,
}

/// Serialized once and shared: every recipient of a broadcast holds the same bytes.
#[derive(Clone)]
pub(crate) enum OutboundMessage {
    Text(Bytes),
    Close { code: u16, reason: String },
}

impl OutboundMessage {
    fn json(value: &Value) -> Self {
        Self::Text(Bytes::from(value.to_string()))
    }
}

impl From<ActorSocketMessage> for OutboundMessage {
    fn from(message: ActorSocketMessage) -> Self {
        match message {
            ActorSocketMessage::Text { data } => Self::Text(Bytes::from(data)),
            ActorSocketMessage::Binary { .. } => Self::Close {
                code: 4400,
                reason: "actor produced a binary message".into(),
            },
        }
    }
}

impl Default for SocketRegistry {
    fn default() -> Self {
        Self {
            max_connections: DEFAULT_MAX_CONNECTIONS,
            entries: Default::default(),
        }
    }
}

impl SocketRegistry {
    pub(crate) fn with_max_connections(max_connections: usize) -> Self {
        Self {
            max_connections,
            ..Self::default()
        }
    }

    pub(crate) async fn project_ids(&self) -> HashSet<String> {
        self.entries
            .read()
            .await
            .keys()
            .map(|actor| actor.project_id.clone())
            .collect()
    }

    pub(crate) async fn close_project(&self, project: &str, code: u16, reason: &str) {
        for (actor, sockets) in self.entries.read().await.iter() {
            if actor.project_id == project {
                for entry in sockets.values() {
                    let _ = entry.outbound.send(OutboundMessage::Close {
                        code,
                        reason: reason.into(),
                    });
                }
            }
        }
    }

    pub(crate) async fn close_all(&self, code: u16, reason: &str) {
        for sockets in self.entries.read().await.values() {
            for entry in sockets.values() {
                let _ = entry.outbound.send(OutboundMessage::Close {
                    code,
                    reason: reason.into(),
                });
            }
        }
    }

    /// Closes the actor's sockets held here: the `only` ones, or all of them.
    pub(crate) async fn close_actor(
        &self,
        actor: &ActorKey,
        only: Option<&BTreeSet<String>>,
        code: u16,
        reason: &str,
    ) {
        if let Some(sockets) = self.entries.read().await.get(actor) {
            for (id, entry) in sockets.iter() {
                if only.is_none_or(|only| only.contains(id)) {
                    let _ = entry.outbound.send(OutboundMessage::Close {
                        code,
                        reason: reason.into(),
                    });
                }
            }
        }
    }

    /// Closes the actor's session sockets held here whose session was issued before
    /// `revoked_before_ms`: the subject's, or every subject's.
    pub(crate) async fn close_sessions(
        &self,
        actor: &ActorKey,
        subject: Option<&str>,
        revoked_before_ms: i64,
    ) {
        let entries = self.entries.read().await;
        let sessions = entries
            .get(actor)
            .into_iter()
            .flat_map(|sockets| sockets.values())
            .filter_map(|entry| entry.session.as_ref());
        for (held, issued_at, revoked) in sessions {
            if subject.is_none_or(|subject| subject == held) && issued_at * 1000 < revoked_before_ms
            {
                revoked.cancel();
            }
        }
    }

    /// Records the session a socket opened with; the token is cancelled when it is revoked.
    pub(crate) async fn admit_session(
        &self,
        actor: &ActorKey,
        connection_id: &str,
        subject: String,
        issued_at: i64,
    ) -> CancellationToken {
        let revoked = CancellationToken::new();
        if let Some(entry) = self
            .entries
            .write()
            .await
            .get_mut(actor)
            .and_then(|sockets| sockets.get_mut(connection_id))
        {
            entry.session = Some((subject, issued_at, revoked.clone()));
        }
        revoked
    }

    pub(crate) async fn holds_any(
        &self,
        actor: &ActorKey,
        connection_ids: &BTreeSet<String>,
    ) -> bool {
        self.entries
            .read()
            .await
            .get(actor)
            .is_some_and(|sockets| connection_ids.iter().any(|id| sockets.contains_key(id)))
    }

    pub(crate) async fn insert(
        &self,
        actor: &ActorKey,
        connection: ActorSocketConnection,
        outbound: SocketSender,
    ) -> bool {
        let mut entries = self.entries.write().await;
        let connections = entries.entry(actor.clone()).or_default();
        if connections.len() >= self.max_connections {
            return false;
        }
        connections.insert(
            connection.id.clone(),
            RegisteredSocket {
                connection,
                outbound,
                open: false,
                state_ready: false,
                session: None,
            },
        );
        true
    }

    pub(crate) async fn remove(
        &self,
        actor: &ActorKey,
        connection_id: &str,
    ) -> Option<ActorSocketConnection> {
        let mut entries = self.entries.write().await;
        let connections = entries.get_mut(actor)?;
        let removed = connections.remove(connection_id).map(|entry| {
            if entry.open {
                connections.active -= 1;
            }
            entry.connection
        });
        if connections.is_empty() && connections.auto_response.is_none() {
            entries.remove(actor);
        }
        removed
    }

    pub(crate) async fn connections_with_tag(
        &self,
        actor: &ActorKey,
        tag: Option<&str>,
    ) -> Vec<ActorSocketConnection> {
        self.entries
            .read()
            .await
            .get(actor)
            .map(|room| {
                room.values()
                    .filter(|entry| {
                        entry.open
                            && tag.is_none_or(|tag| {
                                entry.connection.tags.iter().any(|value| value == tag)
                            })
                    })
                    .map(|entry| entry.connection.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) async fn count(&self, actor: &ActorKey) -> usize {
        self.entries
            .read()
            .await
            .get(actor)
            .map_or(0, |room| room.active)
    }

    pub(crate) async fn auto_response(&self, actor: &ActorKey, message: &str) -> Option<String> {
        self.entries
            .read()
            .await
            .get(actor)
            .and_then(|room| room.auto_response.as_ref())
            .filter(|(request, _)| request == message)
            .map(|(_, response)| response.clone())
    }

    pub(crate) async fn prepare_event(
        &self,
        actor: &ActorKey,
        event: ActorSocketEvent,
    ) -> (ActorSocketEvent, Vec<ActorSocketConnection>) {
        match event {
            ActorSocketEvent::Connect { connection } => {
                let connections = vec![connection.clone()];
                (ActorSocketEvent::Connect { connection }, connections)
            }
            ActorSocketEvent::Message {
                connection_id,
                message,
            } => {
                let connections = self
                    .connection(actor, &connection_id)
                    .await
                    .into_iter()
                    .collect();
                (
                    ActorSocketEvent::Message {
                        connection_id,
                        message,
                    },
                    connections,
                )
            }
            ActorSocketEvent::Disconnect {
                connection,
                code,
                reason,
                was_clean,
            } => {
                let connection = self
                    .remove(actor, &connection.id)
                    .await
                    .unwrap_or(connection);
                (
                    ActorSocketEvent::Disconnect {
                        connection,
                        code,
                        reason,
                        was_clean,
                    },
                    vec![],
                )
            }
        }
    }

    pub(crate) async fn apply(&self, actor: &ActorKey, effects: Vec<ActorSocketEffect>) {
        for effect in effects {
            self.apply_one(actor, effect).await;
        }
    }

    async fn apply_one(&self, actor: &ActorKey, effect: ActorSocketEffect) {
        match effect {
            ActorSocketEffect::SetAutoResponse { request, response } => {
                let mut entries = self.entries.write().await;
                match request.zip(response) {
                    Some(pair) => {
                        entries.entry(actor.clone()).or_default().auto_response = Some(pair)
                    }
                    None => {
                        if let Some(room) = entries.get_mut(actor) {
                            room.auto_response = None;
                            if room.is_empty() {
                                entries.remove(actor);
                            }
                        }
                    }
                }
            }
            ActorSocketEffect::StateSnapshot {
                connection_id,
                state,
                version,
            } => {
                let Some(version) = version else {
                    return;
                };
                let mut entries = self.entries.write().await;
                if let Some(entry) = entries
                    .get_mut(actor)
                    .and_then(|connections| connections.get_mut(&connection_id))
                {
                    entry.state_ready = true;
                    let _ = entry.outbound.send(OutboundMessage::json(
                        &serde_json::json!({ "type":"state", "state":state, "version":version }),
                    ));
                }
            }
            ActorSocketEffect::StateUpdate {
                changes,
                removed,
                except_connection_ids,
                version,
            } => {
                let Some(version) = version else {
                    return;
                };
                let except_connection_ids: HashSet<_> = except_connection_ids.into_iter().collect();
                let entries = self.entries.read().await;
                if let Some(connections) = entries.get(actor) {
                    let message = OutboundMessage::json(
                        &serde_json::json!({ "type":"state_update", "changes":changes, "removed":removed, "version":version }),
                    );
                    for entry in connections.values().filter(|entry| {
                        entry.state_ready && !except_connection_ids.contains(&entry.connection.id)
                    }) {
                        let _ = entry.outbound.send(message.clone());
                    }
                }
            }
            ActorSocketEffect::Broadcast {
                message,
                except_connection_ids,
                tags,
                tag_match,
            } => {
                let except_connection_ids: HashSet<_> = except_connection_ids.into_iter().collect();
                let recipients = self
                    .entries
                    .read()
                    .await
                    .get(actor)
                    .map(|connections| {
                        connections
                            .values()
                            .filter(|entry| {
                                entry.open
                                    && !except_connection_ids.contains(&entry.connection.id)
                                    && (tags.is_empty()
                                        || match tag_match {
                                            ActorSocketTagMatch::All => tags
                                                .iter()
                                                .all(|tag| entry.connection.tags.contains(tag)),
                                            ActorSocketTagMatch::Any => tags
                                                .iter()
                                                .any(|tag| entry.connection.tags.contains(tag)),
                                        })
                            })
                            .map(|entry| entry.outbound.clone())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                let message = OutboundMessage::from(message);
                for sender in recipients {
                    let _ = sender.send(message.clone());
                }
            }
            ActorSocketEffect::SetMetadata {
                connection_id,
                metadata,
            } => {
                if let Some(entry) = self
                    .entries
                    .write()
                    .await
                    .get_mut(actor)
                    .and_then(|connections| connections.get_mut(&connection_id))
                {
                    entry.connection.metadata = metadata;
                }
            }
            ActorSocketEffect::SetTags {
                connection_id,
                tags,
            } => {
                if let Some(entry) = self
                    .entries
                    .write()
                    .await
                    .get_mut(actor)
                    .and_then(|connections| connections.get_mut(&connection_id))
                {
                    entry.connection.tags = tags;
                }
            }
            ActorSocketEffect::Send {
                connection_id,
                message,
            } => {
                if let Some(sender) = self.sender(actor, &connection_id).await {
                    let _ = sender.send(OutboundMessage::from(message));
                }
            }
            ActorSocketEffect::Close {
                connection_id,
                code,
                reason,
            }
            | ActorSocketEffect::Reject {
                connection_id,
                code,
                reason,
            } => {
                if let Some(sender) = self.sender(actor, &connection_id).await {
                    let _ = sender.send(OutboundMessage::Close { code, reason });
                }
            }
        }
    }

    pub(crate) async fn connection(
        &self,
        actor: &ActorKey,
        connection_id: &str,
    ) -> Option<ActorSocketConnection> {
        self.entries
            .read()
            .await
            .get(actor)
            .and_then(|connections| connections.get(connection_id))
            .map(|entry| entry.connection.clone())
    }

    async fn sender(&self, actor: &ActorKey, connection_id: &str) -> Option<SocketSender> {
        self.entries
            .read()
            .await
            .get(actor)
            .and_then(|connections| connections.get(connection_id))
            .map(|entry| entry.outbound.clone())
    }

    pub(crate) async fn activate(&self, actor: &ActorKey, connection_id: &str) {
        let mut entries = self.entries.write().await;
        if let Some(room) = entries.get_mut(actor) {
            if let Some(entry) = room.get_mut(connection_id) {
                if !entry.open {
                    entry.open = true;
                    room.active += 1;
                }
            }
        }
    }
}

pub(crate) type SocketSender = mpsc::UnboundedSender<OutboundMessage>;
pub(crate) type SocketReceiver = mpsc::UnboundedReceiver<OutboundMessage>;

pub(crate) fn socket_channel() -> (SocketSender, SocketReceiver) {
    mpsc::unbounded_channel()
}

#[cfg(test)]
#[path = "../../tests/unit/sockets/mod.rs"]
mod tests;
