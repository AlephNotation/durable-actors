use anyhow::{Result, ensure};
use axum::{
    Router,
    body::Body,
    extract::{Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header::SEC_WEBSOCKET_PROTOCOL},
    response::Response,
    routing::get,
};
use futures_util::SinkExt;
use serde::Deserialize;
use std::sync::Arc;

use super::{
    issuer::ActorJwtIssuer, public_api::PublicApiState, session::SessionVerifier,
    socket_gateway::SocketGateway, socket_ticket::SocketTicketVerifier,
};
use crate::{
    actor::ActorKey,
    control_plane::socket_gateway::GatewaySocketDispatcher,
    sockets::{
        browser::{SocketAdmission, SocketDispatcher, SocketServerState, SocketSession, run},
        socket_options,
    },
};

/// Browsers offer this subprotocol with their session token as a second one, which keeps the
/// token out of the URL.
const SESSION_PROTOCOL: &str = "durable-actors";

/// Where a gateway sends its sockets' events: to actor hosts, or through the control plane.
pub(super) trait SocketBackend: Send + Sync {
    fn dispatcher(&self, sockets: Arc<SocketGateway>, generation: u64)
    -> Arc<dyn SocketDispatcher>;
}

impl SocketBackend for PublicApiState {
    fn dispatcher(
        &self,
        sockets: Arc<SocketGateway>,
        generation: u64,
    ) -> Arc<dyn SocketDispatcher> {
        Arc::new(GatewaySocketDispatcher {
            gateway: sockets,
            api: self.clone(),
            generation,
        })
    }
}

#[derive(Clone)]
pub(super) struct Gateway {
    pub origin: String,
    sockets: SocketTicketVerifier,
    sessions: SessionVerifier,
    pub(super) connections: Arc<SocketGateway>,
}

impl Gateway {
    pub(super) fn new(
        issuer: &ActorJwtIssuer,
        origin: String,
        connections: Arc<SocketGateway>,
    ) -> Result<Self> {
        Ok(Self {
            origin,
            connections,
            sockets: issuer.socket_verifier()?,
            sessions: issuer.session_verifier()?,
        })
    }

    pub fn router(self, backend: Arc<dyn SocketBackend>) -> Router {
        Router::new()
            .route("/v1/socket", get(connect))
            .with_state((self, backend))
    }
}

pub(super) fn backend_origin(route: &str) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(route)?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none(),
        "invalid host origin"
    );
    Ok(url)
}

/// Either a socket ticket's `key`, or the actor a session socket connects to.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SocketQuery {
    key: Option<String>,
    project: Option<String>,
    actor_name: Option<String>,
    actor_id: Option<String>,
}

async fn connect(
    State((gateway, backend)): State<(Gateway, Arc<dyn SocketBackend>)>,
    Query(query): Query<SocketQuery>,
    headers: HeaderMap,
    upgrade: yawc::IncomingUpgrade,
) -> Result<Response, StatusCode> {
    let (admission, session) = match query.key {
        Some(key) => {
            let ticket = gateway
                .sockets
                .verify(&key)
                .map_err(|_| StatusCode::UNAUTHORIZED)?;
            (SocketAdmission::from(ticket), None)
        }
        None => {
            let (admission, session) = session_admission(&gateway.sessions, query, &headers)?;
            (admission, Some(session))
        }
    };
    let connections = gateway.connections.clone();
    if !connections.accepting() {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let generation = connections
        .generation()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let state = SocketServerState {
        registry: connections.registry.clone(),
        dispatcher: backend.dispatcher(connections.clone(), generation),
        events: connections.events.clone(),
        stop: connections.closing.clone(),
    };
    let (mut response, socket) = upgrade
        .upgrade(socket_options())
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if session.is_some() {
        response.headers_mut().insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(SESSION_PROTOCOL),
        );
    }
    connections.sockets.clone().spawn(async move {
        let Ok(mut socket) = socket.await else {
            return;
        };
        let actor = admission.actor.clone();
        if connections.bus.watch(&actor).await.is_err() {
            let _ = socket
                .send(yawc::Frame::close(
                    1013.into(),
                    "socket gateway unavailable",
                ))
                .await;
            return;
        }
        run(socket, state, admission, session).await;
        connections.bus.unwatch(&actor).await;
    });
    Ok(response.map(Body::new))
}

fn session_admission(
    sessions: &SessionVerifier,
    query: SocketQuery,
    headers: &HeaderMap,
) -> Result<(SocketAdmission, SocketSession), StatusCode> {
    let (Some(project_id), Some(actor_name), Some(actor_id)) =
        (query.project, query.actor_name, query.actor_id)
    else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    let actor = ActorKey {
        project_id,
        actor_name,
        actor_id,
    };
    actor.validate().map_err(|_| StatusCode::BAD_REQUEST)?;
    let token = session_token(headers).ok_or(StatusCode::UNAUTHORIZED)?;
    let session = sessions
        .admit_socket(token, &actor)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;
    let admission = SocketAdmission {
        actor,
        home_region: None,
        metadata: session.metadata.clone().unwrap_or(serde_json::Value::Null),
    };
    Ok((
        admission,
        SocketSession {
            token: token.to_owned(),
            subject: session.subject,
            issued_at: session.iat,
            expires_at_ms: session.expires_at.saturating_mul(1000),
            verifier: sessions.clone(),
        },
    ))
}

fn session_token(headers: &HeaderMap) -> Option<&str> {
    let protocols: Vec<&str> = headers
        .get_all(SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .collect();
    if !protocols.contains(&SESSION_PROTOCOL) {
        return None;
    }
    protocols
        .into_iter()
        .find(|protocol| *protocol != SESSION_PROTOCOL)
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/gateway.rs"]
mod tests;
