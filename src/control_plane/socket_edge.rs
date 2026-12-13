use std::{env, future::Future, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use axum::{Router, extract::State, http::StatusCode, routing::get};
use futures_util::FutureExt;
use tokio::time::Instant;
use tracing::info;

use super::{
    CONTROL_PLANE_REQUEST_TIMEOUT,
    gateway::{Gateway, SocketBackend},
    issuer::ActorJwtIssuer,
    process::{
        DEFAULT_AUTHORITY_AUDIENCE, DEFAULT_INVOCATION_AUDIENCE, DEFAULT_JWT_ISSUER,
        DEFAULT_JWT_TTL_SECONDS, SOCKET_BUS_NAMESPACE, platform_events, platform_telemetry_config,
        redis_config, required, validated_http_url,
    },
    socket_bus::RedisSocketBus,
    socket_gateway::{EdgeSocketEvent, SocketEventReply, SocketGateway},
};
use crate::{
    actor::{
        ActorInvocation, ActorKey, ActorSocketConnection, ActorSocketEffect, ActorSocketInvocation,
    },
    platform_events::{NoPlatformEvents, PlatformEvents, sockets::SocketEvent},
    redis_client::{Redis, RedisConfig},
    sockets::{
        SocketRegistry,
        browser::{SocketAdmission, SocketDispatcher},
    },
};

/// Holds browser WebSockets and hands their events to the control plane, so control-plane
/// releases leave the sockets open.
pub async fn serve_socket_edge(
    config: SocketEdgeConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let stop = tokio_util::sync::CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    let sockets = start_sockets(&config, &stop)?;
    let backend = Arc::new(ControlPlaneBackend::new(&config)?);
    // The edge issues no socket tickets, so it has no public origin to put in them.
    let gateway = Gateway::new(&config.issuer()?, String::new(), sockets.clone())?;
    let routes = Router::new()
        .route("/healthz", get(health))
        .with_state(sockets.clone())
        .merge(gateway.router(backend));
    let listener = tokio::net::TcpListener::bind(config.bind)
        .await
        .context("bind durable-actors socket edge")?;
    info!(bind = %config.bind, "durable-actors socket edge is ready");
    let shutdown = shutdown.shared();
    let served = axum::serve(listener, routes).with_graceful_shutdown(shutdown.clone());
    let served = async { served.await.context("serve durable-actors socket edge") };
    tokio::try_join!(served, sockets.drain_on(shutdown))?;
    Ok(())
}

fn start_sockets(
    config: &SocketEdgeConfig,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<Arc<SocketGateway>> {
    let bus = RedisSocketBus::start(
        Redis::connect(&config.redis)?,
        SOCKET_BUS_NAMESPACE,
        config.max_socket_connections,
        true,
        stop.child_token(),
    )?;
    let events: Arc<dyn PlatformEvents<SocketEvent>> =
        match platform_events(config.platform_telemetry.as_ref())? {
            Some(events) => events,
            None => Arc::new(NoPlatformEvents),
        };
    SocketGateway::start(
        bus,
        true,
        stop.child_token(),
        reqwest::Client::new(),
        events,
    )
}

async fn health(State(sockets): State<Arc<SocketGateway>>) -> (StatusCode, &'static str) {
    match sockets.generation() {
        Some(_) => (StatusCode::OK, "ok"),
        None => (StatusCode::SERVICE_UNAVAILABLE, "socket bus unavailable"),
    }
}

/// Only what the edge needs, so control-plane settings can change without touching it.
pub struct SocketEdgeConfig {
    pub bind: SocketAddr,
    pub control_plane_url: String,
    pub api_key: Option<String>,
    pub redis: RedisConfig,
    pub max_socket_connections: usize,
    pub jwt_signing_key: String,
    pub jwt_key_id: String,
    pub jwt_issuer: String,
    pub authority_audience: String,
    pub platform_telemetry: Option<super::PlatformTelemetryConfig>,
}

impl SocketEdgeConfig {
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|name| env::var(name).ok())
    }

    fn from_lookup(mut get: impl FnMut(&str) -> Option<String>) -> Result<Self> {
        Ok(Self {
            bind: get("DURABLE_ACTORS_CONTROL_PLANE_BIND")
                .unwrap_or_else(|| "127.0.0.1:7100".into())
                .parse()
                .context("DURABLE_ACTORS_CONTROL_PLANE_BIND must be a socket address")?,
            control_plane_url: validated_http_url(
                &required(&mut get, "DURABLE_ACTORS_CONTROL_PLANE_URL")?,
                "DURABLE_ACTORS_CONTROL_PLANE_URL",
            )?,
            api_key: get("DURABLE_ACTORS_SECRET"),
            redis: redis_config(&mut get)?
                .context("the socket edge requires DURABLE_ACTORS_REDIS_URL")?,
            max_socket_connections: crate::sockets::max_connections(&mut get)?,
            jwt_signing_key: required(&mut get, "DURABLE_ACTORS_JWT_SIGNING_KEY")?,
            jwt_key_id: get("DURABLE_ACTORS_JWT_KEY_ID").unwrap_or_else(|| "primary".into()),
            jwt_issuer: get("DURABLE_ACTORS_JWT_ISSUER")
                .unwrap_or_else(|| DEFAULT_JWT_ISSUER.into()),
            authority_audience: get("DURABLE_ACTORS_AUTHORITY_JWT_AUDIENCE")
                .unwrap_or_else(|| DEFAULT_AUTHORITY_AUDIENCE.into()),
            platform_telemetry: platform_telemetry_config(&mut get)?,
        })
    }

    /// Verifies socket tickets; the edge never issues tokens.
    fn issuer(&self) -> Result<ActorJwtIssuer> {
        ActorJwtIssuer::from_base64_pkcs8(
            &self.jwt_signing_key,
            self.jwt_key_id.clone(),
            self.jwt_issuer.clone(),
            self.authority_audience.clone(),
            DEFAULT_INVOCATION_AUDIENCE,
            Duration::from_secs(DEFAULT_JWT_TTL_SECONDS),
        )
    }
}

/// Sends socket events to whichever control-plane replica the service picks.
#[derive(Clone)]
struct ControlPlaneBackend {
    http: reqwest::Client,
    origin: String,
    url: String,
    api_key: Option<String>,
}

impl ControlPlaneBackend {
    fn new(config: &SocketEdgeConfig) -> Result<Self> {
        Ok(Self {
            // No total timeout: like a gateway's, an accepted event may wait on its actor.
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .build()?,
            origin: config.control_plane_url.trim_end_matches('/').to_owned(),
            url: format!(
                "{}/internal/socket-events",
                config.control_plane_url.trim_end_matches('/')
            ),
            api_key: config.api_key.clone(),
        })
    }
}

impl SocketBackend for ControlPlaneBackend {
    fn dispatcher(
        &self,
        sockets: Arc<SocketGateway>,
        generation: u64,
    ) -> Arc<dyn SocketDispatcher> {
        Arc::new(EdgeSocketDispatcher {
            backend: self.clone(),
            sockets,
            generation,
        })
    }
}

struct EdgeSocketDispatcher {
    backend: ControlPlaneBackend,
    sockets: Arc<SocketGateway>,
    generation: u64,
}

#[async_trait]
impl SocketDispatcher for EdgeSocketDispatcher {
    fn ensure_authority(&self) -> Result<()> {
        self.sockets.ensure_delivery(self.generation)
    }

    async fn dispatch(
        &self,
        admission: &SocketAdmission,
        invocation: ActorSocketInvocation,
    ) -> Result<Vec<ActorSocketEffect>> {
        let event = EdgeSocketEvent {
            home_region: admission.home_region.clone(),
            invocation,
        };
        let result = self.send(&event).await;
        if let Err(error) = &result {
            tracing::warn!(actor = %admission.actor.storage_key().as_str(), error = %format!("{error:#}"), "socket event delivery failed");
        }
        result
    }

    async fn invoke(
        &self,
        admission: &SocketAdmission,
        token: &str,
        invocation: ActorInvocation,
    ) -> serde_json::Value {
        self.call(admission, token, &invocation)
            .await
            .unwrap_or_else(|error| {
                serde_json::json!({"type": "failed", "code": "outcome_unknown", "message": format!("{error:#}")})
            })
    }

    async fn deliver(
        &self,
        _: &SocketRegistry,
        actor: &ActorKey,
        effects: Vec<ActorSocketEffect>,
    ) -> Result<()> {
        self.sockets.publish(actor, effects);
        Ok(())
    }

    async fn hold(&self, admission: &SocketAdmission, connection: &ActorSocketConnection) {
        self.sockets.bus.hold(&admission.actor, connection).await;
    }

    async fn release(&self, _: &SocketAdmission, connection_id: &str) {
        self.sockets.bus.release(connection_id).await;
    }
}

impl EdgeSocketDispatcher {
    /// Calls the control plane's invoke route as the socket's session.
    async fn call(
        &self,
        admission: &SocketAdmission,
        token: &str,
        invocation: &ActorInvocation,
    ) -> Result<serde_json::Value> {
        let actor = &invocation.actor;
        let reply: serde_json::Value = self
            .backend
            .http
            .post(format!(
                "{}/v1/projects/{}/actors/{}/{}/invoke",
                self.backend.origin, actor.project_id, actor.actor_name, actor.actor_id
            ))
            .bearer_auth(token)
            .json(&serde_json::json!({
                "requestId": invocation.request_id,
                "method": invocation.method,
                "args": invocation.args,
                "homeRegion": admission.home_region,
            }))
            .send()
            .await?
            .json()
            .await?;
        Ok(match reply {
            serde_json::Value::Object(mut reply) if reply.contains_key("outcome") => {
                reply.remove("outcome").unwrap_or_default()
            }
            serde_json::Value::Object(mut reply) => {
                let error = reply.remove("error").unwrap_or_default();
                serde_json::json!({"type": "failed", "code": error["code"], "message": error["message"]})
            }
            _ => anyhow::bail!("invalid invoke reply"),
        })
    }

    /// Retries only while the event surely did not run: no control plane took the connection,
    /// or one answered that it did not execute it.
    async fn send(&self, event: &EdgeSocketEvent) -> Result<Vec<ActorSocketEffect>> {
        let deadline = Instant::now() + CONTROL_PLANE_REQUEST_TIMEOUT;
        loop {
            ensure!(!self.sockets.stop.is_cancelled(), "socket edge stopping");
            ensure!(
                Instant::now() < deadline,
                "control plane remained unavailable"
            );
            let mut request = self.backend.http.post(&self.backend.url).json(event);
            if let Some(api_key) = &self.backend.api_key {
                request = request.bearer_auth(api_key);
            }
            match request.send().await {
                Err(error) if error.is_connect() => {}
                Err(error) => {
                    return Err(error)
                        .context("socket event outcome unknown; event was not replayed");
                }
                Ok(reply) => match reply.error_for_status()?.json().await? {
                    SocketEventReply::Completed { effects } => return Ok(effects),
                    SocketEventReply::NotExecuted => {}
                    SocketEventReply::Failed { message } => anyhow::bail!("{message}"),
                },
            }
            tokio::select! {
                _ = self.sockets.stop.cancelled() => anyhow::bail!("socket edge stopping"),
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/socket_edge.rs"]
mod tests;
