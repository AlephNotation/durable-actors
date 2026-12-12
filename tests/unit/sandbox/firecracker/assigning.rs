use std::sync::Mutex;

use super::*;
use crate::sandbox::firecracker::{
    Assigned, PendingAssignment, Placement, assigned_body, assigned_reply,
};

/// Starts each VM at once, its host listening at `host`.
struct Node {
    host: String,
    started: tokio::sync::Notify,
    retired: Mutex<Vec<String>>,
}

#[async_trait]
impl Starter for Node {
    async fn start(
        &self,
        request: CreateVm,
        _: Instant,
        _: bool,
    ) -> Result<SpareHandle, CreateError> {
        self.started.notify_one();
        Ok(SpareHandle {
            control_route: self.host.clone(),
            control_token: "spare-token".into(),
            name: request.name,
            resource_id: "node/vm".into(),
            route: "http://10.0.0.9:20000".into(),
            canonical_region: String::new(),
            node: "node".into(),
        })
    }

    fn assigned(&self, _: &str, _: &AssignmentRequest) {}

    async fn retire(&self, name: &str) {
        self.retired.lock().unwrap().push(name.into());
    }
}

async fn serve(router: axum::Router) -> Result<String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(address)
}

/// A sandboxd on this machine, whose VMs' hosts answer `/assign` with `host`.
async fn sandboxd(host: axum::Router) -> Result<(String, Arc<Node>)> {
    let host = serve(host.layer(axum::extract::DefaultBodyLimit::disable())).await?;
    sandboxd_reaching(host, reqwest::Client::new()).await
}

async fn sandboxd_reaching(host: String, hosts: reqwest::Client) -> Result<(String, Arc<Node>)> {
    let node = Arc::new(Node {
        host,
        started: tokio::sync::Notify::new(),
        retired: Mutex::default(),
    });
    let starter: Arc<dyn Starter> = node.clone();
    let route = axum::routing::post(move |body: Body| {
        let (starter, hosts) = (starter.clone(), hosts.clone());
        async move { create(starter, hosts, body, Instant::now()).await }
    });
    let address = serve(axum::Router::new().route("/vms", route)).await?;
    Ok((address.trim_start_matches("http://").into(), node))
}

fn vm() -> CreateVm {
    CreateVm {
        name: "do-actor-one".into(),
        actor: crate::actor::ActorKey {
            project_id: "project".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        },
        resources: Default::default(),
        reserve_cpu: false,
        code: None,
    }
}

fn readiness() -> serde_json::Value {
    serde_json::json!({
        "hostId": "host-1",
        "sessionId": "session",
        "route": "http://10.0.0.9:20000",
        "canonicalRegion": "north-america-west",
        "ownerEpoch": 4,
        "lease": {"id": "host-1", "session_id": "session", "route": "http://10.0.0.9:20000", "expires_at_ms": 9999999999999u64},
    })
}

/// Sends the assignment, or abandons it, once the VM has started.
async fn create_through(
    (sandboxd, node): &(String, Arc<Node>),
    assignment: Option<AssignmentRequest>,
) -> Result<Assigned, Placement> {
    let (send, pending) = tokio::sync::oneshot::channel::<Vec<u8>>();
    let pending: PendingAssignment = pending
        .map(|sent| sent.ok().map(Bytes::from))
        .boxed()
        .shared();
    let sent = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let body = assigned_body(&vm(), pending, sent)?;
    let response = reqwest::Client::new()
        .post(format!("http://{sandboxd}/vms"))
        .body(body);
    let response = tokio::spawn(response.send());
    node.started.notified().await;
    match assignment {
        Some(assignment) => send.send(serde_json::to_vec(&assignment).unwrap()).unwrap(),
        None => drop(send),
    }
    match response.await.unwrap() {
        Ok(response) => assigned_reply(sandboxd, response).await,
        Err(error) => Err(Placement::Failed(error.into())),
    }
}

fn assignment() -> AssignmentRequest {
    AssignmentRequest {
        environment: [("DURABLE_ACTORS_SESSION_ID".to_owned(), "session".to_owned())].into(),
        secrets: Default::default(),
        operation: None,
    }
}

fn invoking(args: Vec<serde_json::Value>) -> AssignmentRequest {
    let invocation = crate::actor::ActorInvocation {
        actor: vm().actor,
        request_id: "first".into(),
        method: "write".into(),
        args: args.into(),
    };
    AssignmentRequest {
        operation: Some(crate::sandbox::assignment::InitialOperation {
            request: crate::sandbox::assignment::InitialRequest::Invoke {
                invocation,
                grant: None,
            },
            routing_ms: 0.0,
        }),
        ..assignment()
    }
}

fn assigned(created: Result<Assigned, Placement>) -> Result<Assigned> {
    created.map_err(|placement| match placement {
        Placement::Full(error) | Placement::Unavailable(error) | Placement::Failed(error) => error,
    })
}

use futures_util::FutureExt;

#[tokio::test]
async fn a_vms_host_gets_its_assignment_from_its_node_and_the_reply_carries_its_readiness()
-> Result<()> {
    let host = axum::Router::new().route(
        "/assign",
        axum::routing::post(
            |headers: axum::http::HeaderMap, Json(assignment): Json<AssignmentRequest>| async move {
                assert_eq!(headers["authorization"], "Bearer spare-token");
                assert_eq!(
                    assignment.environment["DURABLE_ACTORS_HOST_ROUTE"],
                    "http://10.0.0.9:20000"
                );
                Json(readiness())
            },
        ),
    );
    let node = sandboxd(host).await?;
    let (spare, host) = assigned(create_through(&node, Some(assignment())).await)?;
    assert_eq!(spare.name, "do-actor-one");
    assert_eq!(host.owner_epoch, 4);
    assert!(node.1.retired.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn a_start_whose_assignment_is_abandoned_retires_its_vm() -> Result<()> {
    let host = axum::Router::new().route(
        "/assign",
        axum::routing::post(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
    );
    let node = sandboxd(host).await?;
    assert!(create_through(&node, None).await.is_err());
    for _ in 0..200 {
        if *node.1.retired.lock().unwrap() == ["do-actor-one"] {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    anyhow::bail!("the abandoned VM was not retired")
}

#[tokio::test]
async fn a_hosts_decline_reaches_the_control_plane_with_its_reason() -> Result<()> {
    let host = axum::Router::new().route(
        "/assign",
        axum::routing::post(|| async {
            let decline = serde_json::json!({"reason": "code_load_failed", "message": "boom"});
            (StatusCode::CONFLICT, Json(decline))
        }),
    );
    let node = sandboxd(host).await?;
    let Err(Placement::Failed(error)) = create_through(&node, Some(assignment())).await else {
        anyhow::bail!("the declined create did not fail");
    };
    let decline = error
        .downcast_ref::<crate::sandbox::assignment::AssignmentDecline>()
        .context("the host's reason must be kept")?;
    assert_eq!(
        decline.reason,
        crate::sandbox::assignment::DeclineReason::CodeLoadFailed
    );
    assert_eq!(decline.message, "boom");
    assert_eq!(*node.1.retired.lock().unwrap(), ["do-actor-one"]);
    Ok(())
}

#[tokio::test]
async fn a_cold_call_larger_than_32_mib_reaches_its_host() -> Result<()> {
    let argument = "x".repeat(33 << 20);
    let host = axum::Router::new().route(
        "/assign",
        axum::routing::post(|Json(assignment): Json<AssignmentRequest>| async move {
            let Some(operation) = assignment.operation else {
                return Err(StatusCode::BAD_REQUEST);
            };
            let crate::sandbox::assignment::InitialRequest::Invoke { invocation, .. } =
                operation.request
            else {
                return Err(StatusCode::BAD_REQUEST);
            };
            assert!(invocation.args.text().get().len() > 33 << 20);
            Ok(Json(readiness()))
        }),
    );
    let node = sandboxd(host).await?;
    let call = invoking(vec![argument.into()]);
    assigned(create_through(&node, Some(call)).await)?;
    Ok(())
}

#[tokio::test]
async fn a_call_to_a_host_that_stops_answering_fails_once_its_pings_go_unanswered() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let host = format!("http://{}", listener.local_addr()?);
    let frozen = tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((connection, _)) = listener.accept().await {
            open.push(connection);
        }
    });
    let hosts = crate::sandbox::connections::HostConnections::pinging(
        std::time::Duration::from_millis(100),
        std::time::Duration::from_millis(200),
    )?
    .client;
    let node = sandboxd_reaching(host, hosts).await?;
    let created = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        create_through(&node, Some(invoking(Vec::new()))),
    )
    .await
    .context("the call to the frozen host hung")?;
    let Err(Placement::Failed(error)) = created else {
        anyhow::bail!("the call to the frozen host did not fail");
    };
    assert!(error.is::<crate::sandbox::assignment::AssignmentOutcomeUnknown>());
    assert_eq!(*node.1.retired.lock().unwrap(), ["do-actor-one"]);
    frozen.abort();
    Ok(())
}
