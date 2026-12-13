use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures_util::SinkExt;
use tokio::task::JoinHandle;
use yawc::{Frame, HttpWebSocket as WebSocket, WebSocketError, frame::OpCode};

use super::{OutboundMessage, SocketReceiver, SocketRegistry, socket_channel};
use crate::actor::{
    ActorArgs, ActorInvocation, ActorKey, ActorSocketConnection, ActorSocketEffect,
    ActorSocketEvent, ActorSocketInvocation, ActorSocketMessage, validate_socket_effects,
};
use crate::control_plane::{session::SessionVerifier, socket_ticket::SocketTicket};
use crate::platform_events::sockets::{SocketClose, SocketEvent};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// The actor a socket belongs to and the metadata its connection starts with.
#[derive(Clone)]
pub(crate) struct SocketAdmission {
    pub actor: ActorKey,
    pub home_region: Option<String>,
    pub metadata: Value,
}

impl From<SocketTicket> for SocketAdmission {
    fn from(ticket: SocketTicket) -> Self {
        Self {
            actor: ticket.actor,
            home_region: ticket.home_region,
            metadata: ticket.metadata,
        }
    }
}

/// The session a socket was opened with. The socket closes when it expires unless the client
/// sends a renewal, and method calls on the socket run with its current token.
pub(crate) struct SocketSession {
    pub token: String,
    pub subject: String,
    pub issued_at: i64,
    pub expires_at_ms: i64,
    pub verifier: SessionVerifier,
}

pub(crate) const SESSION_EXPIRED: u16 = 4101;
pub(crate) const SESSION_CHANGED: u16 = 4102;
pub(crate) const SESSION_REJECTED: u16 = 4003;
pub(crate) const SESSION_REVOKED: u16 = 4004;

#[async_trait]
pub(crate) trait SocketDispatcher: Send + Sync {
    fn ensure_authority(&self) -> Result<()>;
    async fn dispatch(
        &self,
        admission: &SocketAdmission,
        invocation: ActorSocketInvocation,
    ) -> Result<Vec<ActorSocketEffect>>;
    /// Runs a method call made on the socket as `token`, returning its invocation outcome.
    async fn invoke(
        &self,
        _admission: &SocketAdmission,
        _token: &str,
        _invocation: ActorInvocation,
    ) -> Value {
        json!({"type": "failed", "code": "unavailable", "message": "socket calls are not supported here"})
    }
    async fn deliver(
        &self,
        registry: &SocketRegistry,
        actor: &ActorKey,
        effects: Vec<ActorSocketEffect>,
    ) -> Result<()> {
        registry.apply(actor, effects).await;
        Ok(())
    }
    fn notify(&self, _admission: &SocketAdmission, _event: &ActorSocketEvent) {}
    /// Records an open socket, so its `onDisconnect` runs even if this gateway dies.
    async fn hold(&self, _admission: &SocketAdmission, _connection: &ActorSocketConnection) {}
    /// Called once the socket's `onDisconnect` was sent.
    async fn release(&self, _admission: &SocketAdmission, _connection_id: &str) {}
}

#[derive(Clone)]
pub(crate) struct SocketServerState {
    pub registry: SocketRegistry,
    pub dispatcher: Arc<dyn SocketDispatcher>,
    pub events: Arc<dyn crate::platform_events::PlatformEvents<SocketEvent>>,
    pub stop: CancellationToken,
}

struct Closed {
    code: u16,
    reason: String,
    received: bool,
}

impl Closed {
    fn new(code: u16, reason: impl Into<String>) -> Self {
        Self {
            code,
            reason: reason.into(),
            received: false,
        }
    }
}

pub(crate) async fn run(
    mut socket: WebSocket,
    state: SocketServerState,
    admission: SocketAdmission,
    session: Option<SocketSession>,
) {
    let connection = ActorSocketConnection {
        id: uuid::Uuid::new_v4().to_string(),
        metadata: admission.metadata.clone(),
        tags: vec![],
    };
    let (sender, receiver) = socket_channel();
    if !state
        .registry
        .insert(&admission.actor, connection.clone(), sender)
        .await
    {
        close(
            &mut socket,
            &Closed::new(1013, "actor connection limit reached"),
        )
        .await;
        return;
    }
    let revocation = match &session {
        Some(session) => {
            let (subject, issued_at) = (session.subject.clone(), session.issued_at);
            state
                .registry
                .admit_session(&admission.actor, &connection.id, subject, issued_at)
                .await
        }
        None => CancellationToken::new(),
    };
    state.dispatcher.hold(&admission, &connection).await;
    state.events.record(SocketEvent::Opened {
        actor: admission.actor.clone(),
        connection_id: connection.id.clone(),
        metadata: connection.metadata.clone(),
        at_ms: now_ms(),
    });
    let mut session = Session {
        state,
        admission,
        session,
        connection,
        outbound: receiver,
        pending: VecDeque::new(),
        handler: None,
        traffic: Traffic::default(),
        opened: Instant::now(),
        revocation,
    };
    session.start(ActorSocketEvent::Connect {
        connection: session.connection.clone(),
    });
    let closed = session
        .run(&mut socket)
        .await
        .unwrap_or_else(|closed| closed);
    let was_clean = close(&mut socket, &closed).await;
    session.disconnect(closed, was_clean).await;
}

struct Session {
    state: SocketServerState,
    admission: SocketAdmission,
    session: Option<SocketSession>,
    connection: ActorSocketConnection,
    outbound: SocketReceiver,
    pending: VecDeque<Work>,
    handler: Option<JoinHandle<Handled>>,
    traffic: Traffic,
    opened: Instant,
    revocation: CancellationToken,
}

/// Messages and method calls run one at a time, in the order the socket received them.
enum Work {
    Message(ActorSocketMessage),
    Call {
        id: Value,
        invocation: ActorInvocation,
    },
}

enum Handled {
    Done,
    Failed,
    Reply(Bytes),
}

/// Text messages and their bytes, in each direction.
#[derive(Default)]
struct Traffic {
    messages_in: u64,
    messages_out: u64,
    bytes_in: u64,
    bytes_out: u64,
}

impl Session {
    async fn run(&mut self, socket: &mut WebSocket) -> Result<Closed, Closed> {
        loop {
            let expires_at_ms = self.session.as_ref().map(|session| session.expires_at_ms);
            tokio::select! {
                biased;
                _ = self.state.stop.cancelled() => return Err(Closed::new(1012, "socket gateway stopping")),
                _ = self.revocation.cancelled() => return Err(Closed::new(SESSION_REVOKED, "session revoked")),
                _ = expiry(expires_at_ms) => return Err(Closed::new(SESSION_EXPIRED, "session expired")),
                result = async { self.handler.as_mut().unwrap().await }, if self.handler.is_some() => {
                    self.handler.take();
                    match result.unwrap_or(Handled::Failed) {
                        Handled::Failed => return Err(Closed::new(4400, "actor socket handler failed")),
                        Handled::Reply(reply) => self.send_text(socket, reply).await?,
                        Handled::Done => {}
                    }
                    if let Some(work) = self.pending.pop_front() {
                        self.start_work(work);
                    }
                }
                inbound = socket.next_frame() => self.receive(socket, inbound).await?,
                outbound = self.outbound.recv() => self.send_outbound(socket, outbound.ok_or_else(|| Closed::new(1006, "socket closed"))?).await?,
            }
        }
    }

    async fn receive(
        &mut self,
        socket: &mut WebSocket,
        inbound: Result<Frame, WebSocketError>,
    ) -> Result<(), Closed> {
        let frame = match inbound {
            Ok(frame) => frame,
            Err(WebSocketError::FrameTooLarge) => {
                // yawc has already queued its own 1009 close frame.
                return Err(Closed {
                    received: true,
                    ..Closed::new(1009, "message exceeds 32 MiB")
                });
            }
            Err(_) => return Err(Closed::new(1006, "transport closed")),
        };
        match frame.opcode() {
            OpCode::Text => self.receive_text(socket, frame.as_str()).await,
            OpCode::Close => Err(Closed {
                code: frame.close_code().map_or(1005, u16::from),
                reason: frame
                    .close_reason()
                    .ok()
                    .flatten()
                    .unwrap_or_default()
                    .to_owned(),
                received: true,
            }),
            OpCode::Binary => Err(Closed::new(4400, "socket messages must be JSON text")),
            _ => Ok(()),
        }
    }

    async fn receive_text(&mut self, socket: &mut WebSocket, text: &str) -> Result<(), Closed> {
        self.traffic.messages_in += 1;
        self.traffic.bytes_in += text.len() as u64;
        if let Some(response) = self
            .state
            .registry
            .auto_response(&self.admission.actor, text)
            .await
        {
            return self.send_text(socket, Bytes::from(response)).await;
        }
        if self.session.is_some() && (text.contains("\"$call\"") || text.contains("\"$auth\"")) {
            match control_frame(text) {
                Some(Control::Renew(token)) => {
                    let reply = self.renew(&token)?;
                    return self.send_text(socket, reply).await;
                }
                Some(Control::Call { id, method, args }) => {
                    return self.enqueue(Work::Call {
                        id,
                        invocation: ActorInvocation {
                            request_id: uuid::Uuid::new_v4().to_string(),
                            actor: self.admission.actor.clone(),
                            method,
                            args,
                        },
                    });
                }
                None => {}
            }
        }
        self.enqueue(Work::Message(ActorSocketMessage::Text {
            data: text.to_owned(),
        }))
    }

    /// A renewal must be for the same actor and caller; it replaces the token later calls use.
    fn renew(&mut self, token: &str) -> Result<Bytes, Closed> {
        let session = self.session.as_mut().expect("renewals need a session");
        let renewed = session
            .verifier
            .admit_socket(token, &self.admission.actor)
            .ok()
            .filter(|renewed| renewed.subject == session.subject)
            .ok_or_else(|| Closed::new(SESSION_REJECTED, "session renewal rejected"))?;
        // The connection keeps the metadata it opened with, so new metadata needs a new connection.
        if renewed.metadata.clone().unwrap_or(Value::Null) != self.admission.metadata {
            return Err(Closed::new(SESSION_CHANGED, "session metadata changed"));
        }
        session.token = token.to_owned();
        session.expires_at_ms = renewed.expires_at.saturating_mul(1000);
        Ok(Bytes::from(
            json!({"$auth": {"expiresAtMs": session.expires_at_ms}}).to_string(),
        ))
    }

    fn enqueue(&mut self, work: Work) -> Result<(), Closed> {
        if self.handler.is_none() {
            self.start_work(work);
        } else {
            self.pending.push_back(work);
        }
        Ok(())
    }

    fn start_work(&mut self, work: Work) {
        match work {
            Work::Message(message) => self.start(ActorSocketEvent::Message {
                connection_id: self.connection.id.clone(),
                message,
            }),
            Work::Call { id, invocation } => self.start_call(id, invocation),
        }
    }

    fn start(&mut self, event: ActorSocketEvent) {
        let state = self.state.clone();
        let admission = self.admission.clone();
        self.handler = Some(tokio::spawn(async move {
            match dispatch(&state, &admission, event).await {
                Ok(()) => Handled::Done,
                Err(_) => Handled::Failed,
            }
        }));
    }

    fn start_call(&mut self, id: Value, invocation: ActorInvocation) {
        let state = self.state.clone();
        let admission = self.admission.clone();
        let token = self.session.as_ref().map(|session| session.token.clone());
        self.handler = Some(tokio::spawn(async move {
            let outcome = state
                .dispatcher
                .invoke(&admission, token.as_deref().unwrap_or_default(), invocation)
                .await;
            Handled::Reply(Bytes::from(
                json!({"$call": id, "outcome": outcome}).to_string(),
            ))
        }));
    }

    async fn send_outbound(
        &mut self,
        socket: &mut WebSocket,
        outbound: OutboundMessage,
    ) -> Result<(), Closed> {
        match outbound {
            OutboundMessage::Text(text) => self.send_text(socket, text).await,
            OutboundMessage::Close { code, reason } => Err(Closed::new(code, reason)),
        }
    }

    async fn send_text(&mut self, socket: &mut WebSocket, text: Bytes) -> Result<(), Closed> {
        self.traffic.messages_out += 1;
        self.traffic.bytes_out += text.len() as u64;
        self.state
            .dispatcher
            .ensure_authority()
            .map_err(|_| Closed::new(1012, "socket gateway lost its subscription"))?;
        tokio::select! {
            biased;
            _ = self.state.stop.cancelled() => Err(Closed::new(1012, "socket gateway stopping")),
            result = socket.send(Frame::text(text)) => result.map_err(|_| Closed::new(1006, "transport closed")),
        }
    }

    async fn disconnect(mut self, closed: Closed, was_clean: bool) {
        self.pending.clear();
        let connection = self
            .state
            .registry
            .remove(&self.admission.actor, &self.connection.id)
            .await
            .unwrap_or(self.connection.clone());
        self.state.events.record(SocketEvent::Closed {
            actor: self.admission.actor.clone(),
            connection_id: connection.id.clone(),
            close: SocketClose {
                code: closed.code,
                reason: closed.reason.clone(),
                clean: was_clean,
                messages_in: self.traffic.messages_in,
                messages_out: self.traffic.messages_out,
                bytes_in: self.traffic.bytes_in,
                bytes_out: self.traffic.bytes_out,
                duration_ms: self.opened.elapsed().as_millis() as u64,
            },
            at_ms: now_ms(),
        });
        if let Some(handler) = self.handler.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), handler).await;
        }
        let connection_id = connection.id.clone();
        let event = ActorSocketEvent::Disconnect {
            connection,
            code: closed.code,
            reason: closed.reason,
            was_clean,
        };
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch(&self.state, &self.admission, event),
        )
        .await;
        self.state
            .dispatcher
            .release(&self.admission, &connection_id)
            .await;
    }
}

enum Control {
    Renew(String),
    Call {
        id: Value,
        method: String,
        args: ActorArgs,
    },
}

/// `{"$auth": token}` renews the session; `{"$call": id, "method": ..., "args": [...]}` calls a method.
fn control_frame(text: &str) -> Option<Control> {
    let Value::Object(mut frame) = serde_json::from_str(text).ok()? else {
        return None;
    };
    if let Some(Value::String(token)) = frame.remove("$auth") {
        return Some(Control::Renew(token));
    }
    let id = frame.remove("$call")?;
    let Some(Value::String(method)) = frame.remove("method") else {
        return None;
    };
    let args = match frame.remove("args") {
        Some(Value::Array(args)) => args,
        None => vec![],
        Some(_) => return None,
    };
    Some(Control::Call {
        id,
        method,
        args: ActorArgs::from(args),
    })
}

async fn expiry(expires_at_ms: Option<i64>) {
    let Some(expires_at_ms) = expires_at_ms else {
        return std::future::pending().await;
    };
    let remaining = expires_at_ms.saturating_sub(now_ms() as i64).max(0) as u64;
    tokio::time::sleep(Duration::from_millis(remaining)).await;
}

fn now_ms() -> u64 {
    use crate::clock::{Clock, SystemClock};
    SystemClock.now_ms().unwrap_or_default()
}

async fn close(socket: &mut WebSocket, closed: &Closed) -> bool {
    if closed.code == 1006 {
        return false;
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        if closed.received {
            // yawc queues its close reply and sends it on the next read, which then ends.
            return matches!(
                socket.next_frame().await,
                Err(WebSocketError::ConnectionClosed)
            );
        }
        if socket
            .send(Frame::close(closed.code.into(), &closed.reason))
            .await
            .is_err()
        {
            return false;
        }
        while let Ok(frame) = socket.next_frame().await {
            if frame.opcode() == OpCode::Close {
                return socket.flush().await.is_ok();
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

async fn dispatch(
    state: &SocketServerState,
    admission: &SocketAdmission,
    event: ActorSocketEvent,
) -> Result<()> {
    // A stopping gateway still tells actors that its sockets closed.
    ensure!(
        !state.stop.is_cancelled() || matches!(event, ActorSocketEvent::Disconnect { .. }),
        "socket gateway stopping"
    );
    state.dispatcher.ensure_authority()?;
    let (event, connections) = state.registry.prepare_event(&admission.actor, event).await;
    let invocation = ActorSocketInvocation {
        request_id: uuid::Uuid::new_v4().to_string(),
        actor: admission.actor.clone(),
        event: event.clone(),
        connections,
    };
    let effects = state.dispatcher.dispatch(admission, invocation).await?;
    state.dispatcher.ensure_authority()?;
    validate_socket_effects(&effects)?;
    if let ActorSocketEvent::Connect { connection } = &event {
        let rejected = effects.iter().any(|effect| {
            matches!(effect,
            ActorSocketEffect::Close { connection_id, .. }
                | ActorSocketEffect::Reject { connection_id, .. } if connection_id == &connection.id)
        });
        if !rejected {
            state
                .registry
                .activate(&admission.actor, &connection.id)
                .await;
        }
    }
    if !effects.is_empty() {
        state
            .dispatcher
            .deliver(&state.registry, &admission.actor, effects)
            .await?;
    }
    state.dispatcher.notify(admission, &event);
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/sockets/browser.rs"]
mod tests;
