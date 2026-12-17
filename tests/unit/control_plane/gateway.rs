use super::*;
use crate::{
    control_plane::{ActorJwtVerifier, ControlPlaneService},
    request_tracking::HostState,
};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message as UpstreamMessage;

fn test_gateway(
    issuer: &ActorJwtIssuer,
    origin: String,
    hub: &super::super::socket_bus::MemorySocketHub,
) -> Result<Gateway> {
    let sockets = super::super::socket_gateway::SocketGateway::start(
        hub.join(32768),
        true,
        tokio_util::sync::CancellationToken::new(),
        crate::sandbox::connections::HostConnections::new()?.client,
        Arc::new(crate::platform_events::NoPlatformEvents),
    )?;
    Gateway::new(issuer, origin, sockets)
}

#[tokio::test]
async fn gateways_keep_connections_and_metadata_when_the_actor_host_changes() -> Result<()> {
    use super::super::{
        ActorTokenPurpose,
        admin::{AdminRegistry, AdminService, HostLaunchSpec, LocalAdminRegistry},
        socket_gateway::{SocketEventReply, SocketEventRequest},
    };
    use crate::actor::{ActorKey, ActorSocketEffect, ActorSocketEvent, ActorSocketMessage};
    use axum::response::IntoResponse;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let issuer = super::super::service::tests::test_issuer()?;
    let retiring = Arc::new(AtomicBool::new(false));
    let rejections = Arc::new(AtomicUsize::new(4));
    let uncertain_executions = Arc::new(AtomicUsize::new(0));
    let host_states = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut hosts = Vec::new();
    let mut host_routes = Vec::new();
    for instance in [1, 2] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        host_routes.push(format!("http://{}", listener.local_addr()?));
        let retiring = retiring.clone();
        let rejections = rejections.clone();
        let uncertain_executions = uncertain_executions.clone();
        let host_states = host_states.clone();
        let handler = move |axum::Json(request): axum::Json<SocketEventRequest>| {
            assert!(request.routing_ms.is_finite() && request.routing_ms > 0.0);
            host_states.lock().unwrap().push(request.host_state);
            let retiring = retiring.clone();
            let rejections = rejections.clone();
            let uncertain_executions = uncertain_executions.clone();
            async move {
                if instance == 2
                    && rejections
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                            value.checked_sub(1)
                        })
                        .is_ok()
                {
                    return axum::Json(SocketEventReply::NotExecuted).into_response();
                }
                if instance == 1 && retiring.load(Ordering::SeqCst) {
                    return axum::Json(SocketEventReply::NotExecuted).into_response();
                }
                if matches!(&request.invocation.event, ActorSocketEvent::Message {
                    message: ActorSocketMessage::Text { data }, ..
                } if data == "uncertain")
                {
                    uncertain_executions.fetch_add(1, Ordering::SeqCst);
                    return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                }
                let effects = match request.invocation.event {
                    ActorSocketEvent::Connect { connection } => vec![
                        ActorSocketEffect::SetMetadata {
                            connection_id: connection.id.clone(),
                            metadata: serde_json::json!({"retained":true}),
                        },
                        ActorSocketEffect::Send {
                            connection_id: connection.id,
                            message: ActorSocketMessage::Text {
                                data: "ready".into(),
                            },
                        },
                    ],
                    ActorSocketEvent::Message { connection_id, .. } => {
                        assert_eq!(request.invocation.connections.len(), 1);
                        assert_eq!(
                            request.invocation.connections[0].metadata,
                            serde_json::json!({"retained":true})
                        );
                        vec![ActorSocketEffect::Send {
                            connection_id,
                            message: ActorSocketMessage::Text {
                                data: instance.to_string(),
                            },
                        }]
                    }
                    ActorSocketEvent::Disconnect { .. } => vec![],
                };
                axum::Json(SocketEventReply::Completed { effects }).into_response()
            }
        };
        let routes = Router::new().route(
            "/v1/projects/default/actors/Counter/one/socket-events",
            axum::routing::post(handler),
        );
        hosts.push(tokio::spawn(
            async move { axum::serve(listener, routes).await },
        ));
    }
    let registry = Arc::new(LocalAdminRegistry::default());
    registry
        .register_test_deployment(&HostLaunchSpec {
            image_policy: Default::default(),
            organization_id: "org-test".into(),
            project_id: "default".into(),
            sandboxes: [(
                "Counter".into(),
                super::super::contracts::SandboxOptions {
                    regions: Some(vec!["north-america-east".into()]),
                    ..Default::default()
                },
            )]
            .into(),
            source: None,
            code_snapshot: None,
            image_ref: "image".into(),
            working_directory: "/app".into(),
            actor_entrypoint: None,
            secret_refs: vec![],
        })
        .await?;
    let provisioner = Arc::new(PausedProvisioner {
        route: std::sync::Mutex::new(host_routes[0].clone()),
        started: tokio::sync::Semaphore::new(0),
        ready: tokio::sync::Semaphore::new(0),
        unavailable: AtomicUsize::new(0),
        claims: std::sync::Mutex::new(Vec::new()),
    });
    let ownership = crate::ownership::testing::TestOwnership::default();
    let service = ControlPlaneService::new(
        ownership.ownerships.clone(),
        ActorJwtVerifier::for_scope(
            issuer.verifier_keys_json()?,
            "issuer",
            "authority",
            ActorTokenPurpose::ControlPlane,
            std::time::Duration::from_secs(60),
        )?,
        registry.clone(),
        issuer.clone(),
        provisioner.clone(),
    );
    let hub = super::super::socket_bus::MemorySocketHub::default();
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    let mut servers = Vec::new();
    let mut gateways = Vec::new();
    for _ in 0..2 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let origin = format!("http://{}", listener.local_addr()?);
        let gateway = test_gateway(&issuer, origin, &hub)?;
        let mut service = service.clone();
        service.gateway = Some(gateway.clone());
        let admin = AdminService::new(Some("api-key".into()), registry.clone(), issuer.clone())?;
        let routes = super::super::public_api::router(service, admin);
        servers.push(tokio::spawn(
            async move { axum::serve(listener, routes).await },
        ));
        gateways.push(gateway);
    }
    let result = async {
        let client = reqwest::Client::new();
        let mut sockets = Vec::new();
        for gateway in &gateways {
            let grant: serde_json::Value = client
                .post(format!(
                    "{}/v1/projects/default/actors/Counter/one/find-websocket",
                    gateway.origin
                ))
                .bearer_auth("api-key")
                .json(&serde_json::json!({"metadata":{}}))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let (socket, _) =
                tokio_tungstenite::connect_async(grant["websocketUrl"].as_str().unwrap()).await?;
            sockets.push(socket);
        }
        provisioner.started.acquire().await?.forget();
        provisioner.ready.add_permits(1);
        for socket in &mut sockets {
            assert_eq!(
                socket.next().await.transpose()?,
                Some(UpstreamMessage::Text("ready".into()))
            );
        }
        assert_eq!(
            host_states
                .lock()
                .unwrap()
                .iter()
                .filter(|&&state| state == HostState::Cold)
                .count(),
            1
        );
        assert_eq!(gateways[0].connections.registry.count(&actor).await, 1);
        assert_eq!(gateways[1].connections.registry.count(&actor).await, 1);
        assert_eq!(gateways[1].connections.bus.count(&actor).await?, 2);
        retiring.store(true, Ordering::SeqCst);
        let retired = provisioner.claims.lock().unwrap()[0].record.lease.clone();
        ownership
            .ownerships
            .release(&actor, &retired.id, &retired.session_id, None)
            .await?;
        *provisioner.route.lock().unwrap() = host_routes[1].clone();
        provisioner.unavailable.store(2, Ordering::SeqCst);
        provisioner.ready.add_permits(20);
        for socket in &mut sockets {
            socket.send(UpstreamMessage::Text("message".into())).await?;
            assert_eq!(
                socket.next().await.transpose()?,
                Some(UpstreamMessage::Text("2".into()))
            );
        }
        assert_eq!(provisioner.unavailable.load(Ordering::SeqCst), 0);
        sockets[0]
            .send(UpstreamMessage::Text("uncertain".into()))
            .await?;
        assert!(matches!(
            sockets[0].next().await.transpose()?,
            Some(UpstreamMessage::Close(_))
        ));
        assert_eq!(uncertain_executions.load(Ordering::SeqCst), 1);
        for socket in &mut sockets[1..] {
            socket.close(None).await?;
        }
        let health = format!("{}/healthz", gateways[0].origin);
        assert_eq!(client.get(&health).send().await?.status(), StatusCode::OK);
        gateways[0].connections.stop.cancel();
        assert_eq!(
            client.get(&health).send().await?.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        anyhow::Ok(())
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(15), result).await;
    for gateway in gateways {
        gateway.connections.stop.cancel();
    }
    for server in servers.into_iter().chain(hosts) {
        server.abort();
    }
    result??;
    Ok(())
}

struct PausedProvisioner {
    route: std::sync::Mutex<String>,
    started: tokio::sync::Semaphore,
    ready: tokio::sync::Semaphore,
    unavailable: std::sync::atomic::AtomicUsize,
    claims: std::sync::Mutex<Vec<crate::ownership::ActorClaim>>,
}

#[async_trait::async_trait]
impl super::super::service::HostProvisioner for PausedProvisioner {
    async fn prepare_deployment(
        &self,
        _: &super::super::admin::HostLaunchSpec,
        _: Option<&super::super::admin::HostLaunchSpec>,
        _: &str,
    ) -> Result<(
        super::super::admin::HostLaunchSpec,
        Option<super::super::contracts::PublicActorContract>,
    )> {
        unreachable!()
    }

    async fn ensure_actor_host(
        &self,
        _: &super::super::admin::HostLaunchSpec,
        region: &str,
        actor: &crate::actor::ActorKey,
        claim: &crate::ownership::ActorClaim,
        _node: Option<&str>,
        _: Option<&crate::sandbox::assignment::InitialOperation>,
    ) -> Result<(
        crate::host_leases::HostLease,
        u64,
        Option<crate::payload::JsonText>,
    )> {
        assert_eq!(region, "north-america-east");
        assert_eq!(actor.actor_id, "one");
        assert!(claim.is_new());
        if self
            .unavailable
            .fetch_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |value| value.checked_sub(1),
            )
            .is_ok()
        {
            return Err(anyhow::Error::from(crate::sandbox::HostNotReady)
                .context(super::super::service::Unassigned));
        }
        self.claims.lock().unwrap().push(claim.clone());
        self.started.add_permits(1);
        self.ready.acquire().await?.forget();
        let route = self.route.lock().unwrap().clone();
        Ok((
            crate::ownership::testing::ready_lease(claim, &route),
            claim.record.epoch,
            None,
        ))
    }

    async fn terminate_hosts(
        &self,
        _: &super::super::admin::HostLaunchSpec,
        _: &[String],
    ) -> Result<crate::sandbox::HostTermination> {
        unreachable!()
    }
}

#[tokio::test]
async fn session_sockets_run_calls_renew_and_close_when_the_session_expires() -> Result<()> {
    use super::super::session::SessionScope;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let issuer = super::super::service::tests::test_issuer()?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;
    let session_as = |role: &str, subject: &str, actor_id: &str, lifetime_ms: i64| {
        let scope = SessionScope {
            actor_name: Some("Room".into()),
            actor_id: Some(actor_id.into()),
            metadata: Some(serde_json::json!({"role": role})),
        };
        issuer
            .issue_session("test".into(), subject.into(), now + lifetime_ms, scope)
            .map(|issued| issued.token)
    };
    let session = |subject: &str, actor_id: &str, lifetime_ms: i64| {
        session_as("editor", subject, actor_id, lifetime_ms)
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let hub = super::super::socket_bus::MemorySocketHub::default();
    let gateway = test_gateway(&issuer, format!("http://{address}"), &hub)?;
    let backend = Arc::new(CallBackend::default());
    let router = gateway.clone().router(backend.clone());
    let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router).await
    }));
    let url = format!("ws://{address}/v1/socket?project=test&actorName=Room&actorId=one");
    let connect = |token: Option<String>| {
        let mut request = url.clone().into_client_request().unwrap();
        let protocols = match token {
            Some(token) => format!("durable-actors, {token}"),
            None => "durable-actors".into(),
        };
        request
            .headers_mut()
            .insert("sec-websocket-protocol", protocols.parse().unwrap());
        tokio_tungstenite::connect_async(request)
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        assert!(connect(None).await.is_err());
        assert!(
            connect(Some(session("ada", "two", 300_000)?))
                .await
                .is_err()
        );
        let first = session("ada", "one", 300_000)?;
        let (mut socket, response) = connect(Some(first.clone())).await?;
        assert_eq!(
            response.headers()["sec-websocket-protocol"],
            "durable-actors"
        );
        socket
            .send(UpstreamMessage::Text(
                r#"{"$call":1,"method":"ping","args":[]}"#.into(),
            ))
            .await?;
        let reply: serde_json::Value =
            serde_json::from_str(socket.next().await.unwrap()?.to_text()?)?;
        assert_eq!(
            reply,
            serde_json::json!({"$call": 1, "outcome": {"type": "completed", "result": "ping"}})
        );
        let renewed = session("ada", "one", 200_000)?;
        socket
            .send(UpstreamMessage::Text(
                serde_json::json!({"$auth": renewed}).to_string().into(),
            ))
            .await?;
        let reply: serde_json::Value =
            serde_json::from_str(socket.next().await.unwrap()?.to_text()?)?;
        assert!(reply["$auth"]["expiresAtMs"].as_i64().unwrap() <= now + 200_000);
        socket
            .send(UpstreamMessage::Text(
                r#" {"method":"ping", "$call":"b"}"#.into(),
            ))
            .await?;
        socket.next().await.unwrap()?;
        assert_eq!(*backend.tokens.lock().unwrap(), vec![first, renewed]);
        let other_user = session("bob", "one", 300_000)?;
        socket
            .send(UpstreamMessage::Text(
                serde_json::json!({"$auth": other_user}).to_string().into(),
            ))
            .await?;
        assert!(matches!(
            socket.next().await.transpose()?,
            Some(UpstreamMessage::Close(Some(frame))) if u16::from(frame.code) == 4003
        ));
        let (mut demoted, _) = connect(Some(session("ada", "one", 300_000)?)).await?;
        demoted
            .send(UpstreamMessage::Text(
                serde_json::json!({"$auth": session_as("viewer", "ada", "one", 300_000)?})
                    .to_string()
                    .into(),
            ))
            .await?;
        assert!(matches!(
            demoted.next().await.transpose()?,
            Some(UpstreamMessage::Close(Some(frame))) if u16::from(frame.code) == 4102
        ));
        let (mut expiring, _) = connect(Some(session("ada", "one", 1_500)?)).await?;
        assert!(matches!(
            expiring.next().await.transpose()?,
            Some(UpstreamMessage::Close(Some(frame))) if u16::from(frame.code) == 4101
        ));
        anyhow::Ok(())
    })
    .await;
    gateway.connections.stop.cancel();
    result??;
    Ok(())
}

#[derive(Default)]
struct CallBackend {
    tokens: Arc<std::sync::Mutex<Vec<String>>>,
}

impl SocketBackend for CallBackend {
    fn dispatcher(&self, _: Arc<SocketGateway>, _: u64) -> Arc<dyn SocketDispatcher> {
        Arc::new(CallDispatcher(self.tokens.clone()))
    }
}

struct CallDispatcher(Arc<std::sync::Mutex<Vec<String>>>);

#[async_trait::async_trait]
impl SocketDispatcher for CallDispatcher {
    fn ensure_authority(&self) -> Result<()> {
        Ok(())
    }

    async fn dispatch(
        &self,
        _: &crate::sockets::browser::SocketAdmission,
        _: crate::actor::ActorSocketInvocation,
    ) -> Result<Vec<crate::actor::ActorSocketEffect>> {
        Ok(vec![])
    }

    async fn invoke(
        &self,
        _: &crate::sockets::browser::SocketAdmission,
        token: &str,
        invocation: crate::actor::ActorInvocation,
    ) -> serde_json::Value {
        self.0.lock().unwrap().push(token.to_owned());
        serde_json::json!({"type": "completed", "result": invocation.method})
    }
}

#[tokio::test]
async fn revoking_closes_only_older_sessions_of_the_subject_even_while_busy() -> Result<()> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let issuer = super::super::service::tests::test_issuer()?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;
    let issued = issuer.issue_session(
        "test".into(),
        "ada".into(),
        now + 300_000,
        Default::default(),
    )?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let hub = super::super::socket_bus::MemorySocketHub::default();
    let gateway = test_gateway(&issuer, format!("http://{address}"), &hub)?;
    let router = gateway.clone().router(Arc::new(BusyBackend));
    let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router).await
    }));
    let mut request = format!("ws://{address}/v1/socket?project=test&actorName=Room&actorId=one")
        .into_client_request()?;
    let protocols = format!("durable-actors, {}", issued.token);
    request
        .headers_mut()
        .insert("sec-websocket-protocol", protocols.parse()?);
    let actor = crate::actor::ActorKey {
        project_id: "test".into(),
        actor_name: "Room".into(),
        actor_id: "one".into(),
    };
    let issued_at_ms = now / 1000 * 1000;
    let bus = gateway.connections.bus.clone();
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let (mut socket, _) = tokio_tungstenite::connect_async(request).await?;
        socket.send(UpstreamMessage::Text("busy".into())).await?;
        bus.close_sessions(&actor, Some("bob"), now + 60_000)
            .await?;
        bus.close_sessions(&actor, Some("ada"), issued_at_ms)
            .await?;
        socket.send(UpstreamMessage::Ping("open".into())).await?;
        assert_eq!(
            socket.next().await.transpose()?,
            Some(UpstreamMessage::Pong("open".into()))
        );
        bus.close_sessions(&actor, None, issued_at_ms + 1).await?;
        assert!(matches!(
            socket.next().await.transpose()?,
            Some(UpstreamMessage::Close(Some(frame))) if u16::from(frame.code) == 4004
        ));
        anyhow::Ok(())
    })
    .await;
    gateway.connections.stop.cancel();
    result??;
    Ok(())
}

/// Accepts connects and never finishes handling a message.
struct BusyBackend;

impl SocketBackend for BusyBackend {
    fn dispatcher(&self, _: Arc<SocketGateway>, _: u64) -> Arc<dyn SocketDispatcher> {
        Arc::new(BusyBackend)
    }
}

#[async_trait::async_trait]
impl SocketDispatcher for BusyBackend {
    fn ensure_authority(&self) -> Result<()> {
        Ok(())
    }

    async fn dispatch(
        &self,
        _: &crate::sockets::browser::SocketAdmission,
        invocation: crate::actor::ActorSocketInvocation,
    ) -> Result<Vec<crate::actor::ActorSocketEffect>> {
        if let crate::actor::ActorSocketEvent::Message { .. } = invocation.event {
            std::future::pending::<()>().await;
        }
        Ok(vec![])
    }
}

#[tokio::test]
async fn disconnects_skip_actors_without_a_disconnect_handler() -> Result<()> {
    use super::super::{
        ActorTokenPurpose,
        admin::{AdminRegistry, HostLaunchSpec, LocalAdminRegistry},
        contracts::PublicActorContract,
    };
    use crate::actor::{ActorKey, ActorSocketConnection, ActorSocketEvent, ActorSocketInvocation};
    let issuer = super::super::service::tests::test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "invocation",
        ActorTokenPurpose::Invocation,
        std::time::Duration::from_secs(60),
    )?;
    let mut contract: serde_json::Value = serde_json::from_str(include_str!(
        "../../../sdk/tests/fixtures/public-contract.json"
    ))?;
    contract["actors"][0]["socket"]["handlesDisconnect"] = serde_json::json!(false);
    let actor_name = contract["actors"][0]["actorName"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let registry = Arc::new(LocalAdminRegistry::default());
    registry
        .register_deployment(
            &HostLaunchSpec {
                image_policy: Default::default(),
                organization_id: "org-test".into(),
                sandboxes: Default::default(),
                project_id: "default".into(),
                source: None,
                code_snapshot: None,
                image_ref: "image".into(),
                working_directory: "/app".into(),
                actor_entrypoint: None,
                secret_refs: vec![],
            },
            Some(&PublicActorContract::new(contract)?),
        )
        .await?;
    let service = ControlPlaneService::new(
        crate::ownership::testing::TestOwnership::default().ownerships,
        auth,
        registry,
        issuer,
        Arc::new(super::super::service::tests::UnavailableProvisioner),
    );
    let sockets = super::super::socket_gateway::SocketGateway::start(
        super::super::socket_bus::MemorySocketHub::default().join(32768),
        true,
        tokio_util::sync::CancellationToken::new(),
        crate::sandbox::connections::HostConnections::new()?.client,
        Arc::new(crate::platform_events::NoPlatformEvents),
    )?;

    let effects = sockets
        .dispatch(
            &service,
            None,
            ActorSocketInvocation {
                request_id: "closed".into(),
                actor: ActorKey {
                    project_id: "default".into(),
                    actor_name,
                    actor_id: "one".into(),
                },
                event: ActorSocketEvent::Disconnect {
                    connection: ActorSocketConnection {
                        id: "connection".into(),
                        metadata: serde_json::Value::Null,
                        tags: vec![],
                    },
                    code: 1000,
                    reason: String::new(),
                    was_clean: true,
                },
                connections: vec![],
            },
        )
        .await?;
    assert!(effects.is_empty());
    Ok(())
}
