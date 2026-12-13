use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

struct Cluster {
    creates: AtomicUsize,
    claims: AtomicUsize,
    retires: AtomicUsize,
}
#[async_trait]
impl SandboxCluster for Cluster {
    async fn stopped_spares(&self, _: &[crate::sandbox::SpareHandle]) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
    async fn create_spare(&self, _: &CreateSpareRequest) -> Result<SpareHandle> {
        self.creates.fetch_add(1, Ordering::SeqCst);
        anyhow::bail!("unexpected pod creation")
    }
    fn claimed(&self, _: &SpareHandle) {
        self.claims.fetch_add(1, Ordering::SeqCst);
    }
    async fn retire_spare(&self, _: &SpareHandle) -> Result<()> {
        self.retires.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn customer_secrets() -> CustomerSecrets {
    serde_json::from_value(serde_json::json!({"CUSTOMER_SECRET": "assigned-secret"})).unwrap()
}

#[derive(Default)]
struct Secrets {
    resolved: AtomicUsize,
}
#[async_trait]
impl SecretResolver for Secrets {
    async fn resolve(&self, project_id: &str, revision: &[String]) -> Result<CustomerSecrets> {
        assert_eq!(project_id, "project");
        assert_eq!(revision, ["customer"]);
        self.resolved.fetch_add(1, Ordering::SeqCst);
        Ok(customer_secrets())
    }
}
struct Assign;
#[async_trait]
impl HostAssignment for Assign {
    async fn assign(
        &self,
        spare: &SpareHandle,
        environment: HashMap<String, String>,
        secrets: CustomerSecrets,
        _: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle> {
        assert_eq!(
            environment["DURABLE_ACTORS_ENTRYPOINT"],
            "/customer/actors.mjs"
        );
        assert!(environment["DURABLE_ACTORS_CODE_ARTIFACT"].starts_with("gcs:"));
        assert_eq!(secrets, customer_secrets());
        assert!(
            environment
                .values()
                .all(|value| !value.contains("assigned-secret")),
            "secrets travel apart from the environment"
        );
        let host = HostId::new(environment["DURABLE_ACTORS_HOST_ID"].clone());
        Ok(ActorHostHandle {
            initial_reply: None,
            lease: Some(crate::host_leases::HostLease {
                id: host.clone(),
                session_id: environment["DURABLE_ACTORS_SESSION_ID"].clone(),
                route: spare.route.clone(),
                expires_at_ms: 9999999999999,
            }),
            owner_epoch: 3,
            host_id: host,
            route: spare.route.clone(),
            canonical_region: spare.canonical_region.clone(),
            provisioning: None,
        })
    }
}

#[tokio::test]
async fn prewarmed_assignment_uses_ready_host_without_creating_a_pod() -> Result<()> {
    let cluster = Arc::new(Cluster {
        creates: AtomicUsize::new(0),
        claims: AtomicUsize::new(0),
        retires: AtomicUsize::new(0),
    });
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        name: "gke",
        cluster: cluster.clone(),
        secrets: Arc::new(Secrets::default()),
        assignment: Arc::new(Assign),
    };
    let request = request()?;
    let result = provider.ensure_host(&request).await?;
    assert_eq!(result.owner_epoch, 3);
    let provisioning = result.provisioning.unwrap();
    assert!(provisioning.reused);
    assert!(provisioning.secrets_ms.is_some());
    assert_eq!(cluster.creates.load(Ordering::SeqCst), 0);
    assert_eq!(cluster.claims.load(Ordering::SeqCst), 1);
    Ok(())
}

fn request() -> Result<EnsureHostRequest> {
    let manifest = crate::bundle::ActorBundle {
        bucket: "code-bucket".into(),
        files: vec![crate::bundle::BundleFile {
            path: "actors.mjs".into(),
            object: "code/actors.mjs".into(),
            generation: 1,
            sha256: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
        }],
        disk: None,
    };
    Ok(EnsureHostRequest {
        initial_operation: None,
        ownership_claim: None,
        actor: Some(crate::actor::ActorKey {
            project_id: "project".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        }),
        code_snapshot: Some(manifest.encode()?),
        spare: Some(SpareHandle {
            node: String::new(),
            control_route: "http://10.0.0.1:7102".into(),
            control_token: "token".into(),
            name: "warm".into(),
            resource_id: "sandboxes/warm/uid".into(),
            route: "http://10.0.0.1:7101".into(),
            canonical_region: "north-america-west".into(),
        }),
        resources: ResourceLimits::default(),
        runtime_config: Some("{}".into()),
        host_config_key: "cfg.test".into(),
        canonical_region: "north-america-west".into(),
        host_id: HostId::new("host.v3.test.one"),
        session_id: uuid::Uuid::new_v4().to_string(),
        host_token: "host-jwt".into(),
        slot_token: None,
        preferred_node: None,
        reserve_cpu: false,
        jwt_public_keys: "{}".into(),
        otlp_endpoint: None,
        control_plane_url: "http://control:7100".into(),
        jwt_issuer: "issuer".into(),
        invocation_jwt_audience: "invoke".into(),
        image_ref: "registry/runtime@sha256:abc".into(),
        working_directory: "/customer".into(),
        actor_entrypoint: Some("/customer/actors.mjs".into()),
        secret_refs: vec!["customer".into()],
        host_idle_timeout_ms: 10000,
        host_request_timeout_ms: None,
    })
}

#[test]
fn a_host_in_a_sandbox_created_for_it_gets_a_token_naming_its_slot() -> Result<()> {
    let mut request = request()?;
    let spare = request.spare.take().unwrap();
    let environment = assignment_environment(&request, Some(&spare))?;
    assert_eq!(environment["DURABLE_ACTORS_HOST_TOKEN"], "host-jwt");

    request.slot_token = Some(crate::sandbox::SlotToken(Arc::new(|slot| {
        Ok(format!("host-jwt-in-{slot}"))
    })));
    let environment = assignment_environment(&request, Some(&spare))?;

    assert_eq!(environment["DURABLE_ACTORS_HOST_TOKEN"], "host-jwt-in-uid");
    Ok(())
}

#[test]
fn python_assignment_uses_its_manifest_entrypoint() -> Result<()> {
    let mut request = request()?;
    request.resources.cpu_millis = 500;
    request.resources.memory_mib = 512;
    let mut manifest = crate::bundle::ActorBundle::decode(request.code_snapshot.as_ref().unwrap())?;
    manifest.files[0].path = "actors.pyz".into();
    request.code_snapshot = Some(manifest.encode()?);
    request.actor_entrypoint = Some("actors.pyz".into());
    let environment = assignment_environment(&request, request.spare.as_ref())?;
    assert_eq!(
        environment["DURABLE_ACTORS_ENTRYPOINT"],
        "/customer/actors.pyz"
    );
    assert_eq!(
        serde_json::from_str::<crate::sandbox::ResourceLimits>(
            &environment["DURABLE_ACTORS_HOST_RESOURCES"]
        )?,
        request.resources
    );
    Ok(())
}

struct ExpiredAssignment;
#[async_trait]
impl HostAssignment for ExpiredAssignment {
    async fn assign(
        &self,
        spare: &SpareHandle,
        environment: HashMap<String, String>,
        secrets: CustomerSecrets,
        _: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle> {
        let mut handle = Assign.assign(spare, environment, secrets, None).await?;
        handle.lease.as_mut().unwrap().expires_at_ms = 0;
        Ok(handle)
    }
}

#[tokio::test]
async fn assignment_rejects_a_host_whose_lease_expired_before_its_reply() -> Result<()> {
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        name: "gke",
        secrets: Arc::new(Secrets::default()),
        cluster: Arc::new(Cluster {
            creates: AtomicUsize::new(0),
            claims: AtomicUsize::new(0),
            retires: AtomicUsize::new(0),
        }),
        assignment: Arc::new(ExpiredAssignment),
    };
    assert!(provider.ensure_host(&request()?).await.is_err());
    Ok(())
}

#[tokio::test]
async fn modal_assignment_failure_retires_the_claimed_spare() -> Result<()> {
    let cluster = Arc::new(Cluster {
        creates: AtomicUsize::new(0),
        claims: AtomicUsize::new(0),
        retires: AtomicUsize::new(0),
    });
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        name: "modal",
        secrets: Arc::new(Secrets::default()),
        cluster: cluster.clone(),
        assignment: Arc::new(ExpiredAssignment),
    };
    assert!(provider.ensure_host(&request()?).await.is_err());
    assert_eq!(cluster.retires.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.creates.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn modal_assignment_delivers_resolved_project_secrets() -> Result<()> {
    let mut provider = RemoteSandboxProvider::new(
        "modal",
        Arc::new(Cluster {
            creates: AtomicUsize::new(0),
            claims: AtomicUsize::new(0),
            retires: AtomicUsize::new(0),
        }),
        Arc::new(Secrets::default()),
        HostConnections::new()?,
    )?;
    provider.assignment = Arc::new(Assign);
    let request = request()?;
    let result = provider.ensure_host(&request).await?;
    let provisioning = result.provisioning.unwrap();
    assert_eq!(provisioning.provider, "modal");
    assert!(provisioning.reused);
    assert_eq!(provisioning.resource_id, request.spare.unwrap().resource_id);
    Ok(())
}

struct UnavailableSecrets;
#[async_trait]
impl SecretResolver for UnavailableSecrets {
    async fn resolve(&self, _: &str, _: &[String]) -> Result<CustomerSecrets> {
        anyhow::bail!("secret unavailable")
    }
}

#[tokio::test]
async fn secret_resolution_failure_retires_the_modal_spare_without_assignment() -> Result<()> {
    let cluster = Arc::new(Cluster {
        creates: AtomicUsize::new(0),
        claims: AtomicUsize::new(0),
        retires: AtomicUsize::new(0),
    });
    let provider = RemoteSandboxProvider::new(
        "modal",
        cluster.clone(),
        Arc::new(UnavailableSecrets),
        HostConnections::new()?,
    )?;
    let error = provider.ensure_host(&request()?).await.unwrap_err();
    assert_eq!(error.to_string(), "secret unavailable");
    assert_eq!(cluster.retires.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.creates.load(Ordering::SeqCst), 0);
    Ok(())
}

/// Creates each sandbox a minute after it is asked for.
struct SlowCluster {
    spare: SpareHandle,
    retires: AtomicUsize,
}
#[async_trait]
impl SandboxCluster for SlowCluster {
    async fn stopped_spares(&self, _: &[crate::sandbox::SpareHandle]) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
    async fn create_spare(&self, _: &CreateSpareRequest) -> Result<SpareHandle> {
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(self.spare.clone())
    }
    fn claimed(&self, _: &SpareHandle) {}
    async fn retire_spare(&self, _: &SpareHandle) -> Result<()> {
        self.retires.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn unreadable_secrets_fail_the_start_before_its_sandbox_exists() -> Result<()> {
    let mut request = request()?;
    let cluster = Arc::new(SlowCluster {
        spare: request.spare.take().unwrap(),
        retires: AtomicUsize::new(0),
    });
    let provider = RemoteSandboxProvider::new(
        "gke",
        cluster.clone(),
        Arc::new(UnavailableSecrets),
        HostConnections::new()?,
    )?;
    let started = tokio::time::Instant::now();
    request.image_ref = format!("registry/runtime@sha256:{}", "a".repeat(64));
    let error = provider.ensure_host(&request).await.unwrap_err();
    assert_eq!(error.to_string(), "secret unavailable");
    assert!(started.elapsed() < Duration::from_secs(60));
    tokio::time::sleep(Duration::from_secs(61)).await;
    assert_eq!(cluster.retires.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn unreadable_assignment_operation_reply_has_an_unknown_outcome() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut request = request()?;
    let spare = request.spare.as_mut().unwrap();
    spare.control_route = format!("http://{}", listener.local_addr()?);
    let routes =
        axum::Router::new().route("/assign", axum::routing::post(|| async { "lost reply" }));
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });
    let assignment = HttpAssignment(HostConnections::new()?);
    let operation = assignment::InitialOperation {
        request: assignment::InitialRequest::Invoke {
            invocation: crate::actor::ActorInvocation {
                actor: request.actor.clone().unwrap(),
                request_id: "first".into(),
                method: "read".into(),
                args: Default::default(),
            },
            grant: None,
        },
        routing_ms: 0.0,
    };
    let error = assignment
        .assign(spare, HashMap::new(), Default::default(), Some(operation))
        .await
        .unwrap_err();
    assert!(error.is::<assignment::AssignmentOutcomeUnknown>());
    let error = assignment
        .assign(spare, HashMap::new(), Default::default(), None)
        .await
        .unwrap_err();
    assert!(!error.is::<assignment::AssignmentOutcomeUnknown>());
    server.abort();
    Ok(())
}

#[tokio::test]
async fn declined_assignment_operation_has_a_known_outcome() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut request = request()?;
    let spare = request.spare.as_mut().unwrap();
    spare.control_route = format!("http://{}", listener.local_addr()?);
    let routes = axum::Router::new().route(
        "/assign",
        axum::routing::post(|| async {
            let long = "é".repeat(3000);
            let decline = serde_json::json!({"reason": "code_load_failed", "message": long});
            (axum::http::StatusCode::CONFLICT, axum::Json(decline))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });
    let operation = assignment::InitialOperation {
        request: assignment::InitialRequest::Invoke {
            invocation: crate::actor::ActorInvocation {
                actor: request.actor.clone().unwrap(),
                request_id: "first".into(),
                method: "read".into(),
                args: Default::default(),
            },
            grant: None,
        },
        routing_ms: 0.0,
    };
    let error = HttpAssignment(HostConnections::new()?)
        .assign(spare, HashMap::new(), Default::default(), Some(operation))
        .await
        .unwrap_err();
    assert!(!error.is::<assignment::AssignmentOutcomeUnknown>());
    let decline = error
        .downcast_ref::<assignment::AssignmentDecline>()
        .context("the host's reason must be kept")?;
    assert_eq!(decline.reason, assignment::DeclineReason::CodeLoadFailed);
    assert_eq!(decline.message, "é".repeat(2048));
    server.abort();
    Ok(())
}

struct NoAssignment;
#[async_trait]
impl HostAssignment for NoAssignment {
    async fn assign(
        &self,
        _: &SpareHandle,
        _: HashMap<String, String>,
        _: CustomerSecrets,
        _: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle> {
        panic!("a host without its secrets is not assigned")
    }
}

#[derive(Default)]
struct ActorCluster {
    started: AtomicUsize,
    abandoned: AtomicUsize,
}
#[async_trait]
impl SandboxCluster for ActorCluster {
    async fn stopped_spares(&self, _: &[SpareHandle]) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
    async fn create_spare(&self, _: &CreateSpareRequest) -> Result<SpareHandle> {
        anyhow::bail!("an actor's VM starts with its assignment")
    }
    async fn create_assigned(
        &self,
        request: &CreateSpareRequest,
        assignment: tokio::sync::oneshot::Receiver<Vec<u8>>,
    ) -> Result<Assigned> {
        request.placement.as_ref().context("placement missing")?;
        self.started.fetch_add(1, Ordering::SeqCst);
        let Ok(assignment) = assignment.await else {
            self.abandoned.fetch_add(1, Ordering::SeqCst);
            anyhow::bail!("assignment abandoned");
        };
        let assignment: assignment::AssignmentRequest = serde_json::from_slice(&assignment)?;
        let spare = SpareHandle {
            name: request.name.clone(),
            ..actor_request()?.spare.unwrap()
        };
        assert!(
            !assignment
                .environment
                .contains_key("DURABLE_ACTORS_HOST_ROUTE")
        );
        let mut environment = assignment.environment;
        environment.insert("DURABLE_ACTORS_HOST_ROUTE".into(), spare.route.clone());
        let host = Assign
            .assign(
                &spare,
                environment,
                assignment.secrets,
                assignment.operation,
            )
            .await?;
        Ok((spare, host))
    }
    fn starts_for_actors(&self) -> bool {
        true
    }
    async fn retire_spare(&self, _: &SpareHandle) -> Result<()> {
        Ok(())
    }
}

fn actor_request() -> Result<EnsureHostRequest> {
    Ok(EnsureHostRequest {
        image_ref: format!("registry/runtime@sha256:{}", "a".repeat(64)),
        ..request()?
    })
}

#[tokio::test]
async fn a_prestarted_sandbox_is_taken_by_its_host_with_secrets_resolved_once() -> Result<()> {
    let cluster = Arc::new(ActorCluster::default());
    let secrets = Arc::new(Secrets::default());
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        name: "firecracker",
        cluster: cluster.clone(),
        secrets: secrets.clone(),
        assignment: Arc::new(Assign),
    };
    let mut request = actor_request()?;
    request.spare = None;

    provider.prestart(spare_request(&request), &request.secret_refs);
    provider.ensure_host(&request).await?;

    assert_eq!(cluster.started.load(Ordering::SeqCst), 1);
    assert_eq!(secrets.resolved.load(Ordering::SeqCst), 1);

    request.session_id = uuid::Uuid::new_v4().to_string();
    provider.ensure_host(&request).await?;
    assert_eq!(cluster.started.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn a_sandbox_whose_secrets_fail_is_abandoned_and_its_start_fails() -> Result<()> {
    let cluster = Arc::new(ActorCluster::default());
    let provider = RemoteSandboxProvider {
        prestarts: Default::default(),
        name: "firecracker",
        cluster: cluster.clone(),
        secrets: Arc::new(UnavailableSecrets),
        assignment: Arc::new(NoAssignment),
    };
    let mut request = actor_request()?;
    request.spare = None;

    let error = provider.ensure_host(&request).await.unwrap_err();

    assert_eq!(error.to_string(), "secret unavailable");
    for _ in 0..100 {
        if cluster.abandoned.load(Ordering::SeqCst) == 1 {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    anyhow::bail!("the VM's assignment was not abandoned")
}
