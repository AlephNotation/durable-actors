use std::{sync::Mutex, time::Duration};

use super::super::{ActorTokenPurpose, admin::LocalAdminRegistry};
use super::*;
use crate::ownership::testing::TestOwnership;
use aws_lc_rs::{rand::SystemRandom, signature::Ed25519KeyPair};
use base64::{Engine, engine::general_purpose::STANDARD};

#[path = "delegated_access.rs"]
mod delegated_access;
#[path = "lifecycle.rs"]
mod lifecycle;
#[path = "spare_tiers.rs"]
mod spare_tiers;

fn test_lease(host: &HostId) -> HostLease {
    HostLease {
        id: host.clone(),
        session_id: "00000000-0000-4000-8000-000000000001".into(),
        route: "https://host.example.com".into(),
        expires_at_ms: u64::MAX,
    }
}

pub(crate) struct UnavailableProvisioner;

#[async_trait]
impl HostProvisioner for UnavailableProvisioner {
    async fn prepare_deployment(
        &self,
        source: &HostLaunchSpec,
        _previous: Option<&HostLaunchSpec>,
        _region: &str,
    ) -> Result<(
        HostLaunchSpec,
        Option<crate::control_plane::contracts::PublicActorContract>,
    )> {
        Ok((source.clone(), None))
    }

    async fn ensure_actor_host(
        &self,
        _spec: &HostLaunchSpec,
        _region: &str,
        _actor: &ActorKey,
        _claim: &crate::ownership::ActorClaim,
        _node: Option<&str>,
        _: Option<&crate::sandbox::assignment::InitialOperation>,
    ) -> Result<(HostLease, u64, Option<crate::payload::JsonText>)> {
        anyhow::bail!("host creation is outside this test")
    }

    async fn terminate_hosts(
        &self,
        _spec: &HostLaunchSpec,
        _regions: &[String],
    ) -> Result<HostTermination> {
        anyhow::bail!("host termination is outside this test")
    }
}

struct FakeRetiringProvisioner {
    retired: tokio::sync::mpsc::UnboundedSender<(HostLaunchSpec, Vec<String>)>,
    fail: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl HostProvisioner for FakeRetiringProvisioner {
    async fn prepare_deployment(
        &self,
        source: &HostLaunchSpec,
        _previous: Option<&HostLaunchSpec>,
        _region: &str,
    ) -> Result<(
        HostLaunchSpec,
        Option<crate::control_plane::contracts::PublicActorContract>,
    )> {
        Ok((source.clone(), None))
    }

    async fn ensure_actor_host(
        &self,
        _spec: &HostLaunchSpec,
        _region: &str,
        _actor: &ActorKey,
        _claim: &crate::ownership::ActorClaim,
        _node: Option<&str>,
        _: Option<&crate::sandbox::assignment::InitialOperation>,
    ) -> Result<(HostLease, u64, Option<crate::payload::JsonText>)> {
        anyhow::bail!("host creation is outside this test")
    }

    async fn terminate_hosts(
        &self,
        spec: &HostLaunchSpec,
        regions: &[String],
    ) -> Result<HostTermination> {
        self.retired.send((spec.clone(), regions.to_vec()))?;
        ensure!(
            !self.fail.load(std::sync::atomic::Ordering::Relaxed),
            "termination failed"
        );
        Ok(HostTermination {
            provider: "test".into(),
            resource_ids: vec!["sandbox-1".into()],
        })
    }
}

#[tokio::test]
async fn a_cold_route_claims_the_actor_before_assigning_its_host() -> Result<()> {
    struct Provisioner(String);
    #[async_trait]
    impl HostProvisioner for Provisioner {
        async fn prepare_deployment(
            &self,
            source: &HostLaunchSpec,
            _previous: Option<&HostLaunchSpec>,
            _region: &str,
        ) -> Result<(
            HostLaunchSpec,
            Option<crate::control_plane::contracts::PublicActorContract>,
        )> {
            Ok((source.clone(), None))
        }

        async fn ensure_actor_host(
            &self,
            _: &HostLaunchSpec,
            _: &str,
            _actor: &ActorKey,
            claim: &crate::ownership::ActorClaim,
            _node: Option<&str>,
            _: Option<&crate::sandbox::assignment::InitialOperation>,
        ) -> Result<(HostLease, u64, Option<crate::payload::JsonText>)> {
            Ok((
                crate::ownership::testing::ready_lease(claim, &self.0),
                claim.record.epoch,
                None,
            ))
        }
        async fn terminate_hosts(
            &self,
            _: &HostLaunchSpec,
            _: &[String],
        ) -> Result<HostTermination> {
            anyhow::bail!("unused")
        }
    }
    let issuer = test_issuer()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let route = format!("http://{}", listener.local_addr()?);
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let host_requests = requests.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move || {
                host_requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }
            }),
        )
        .await
    });
    let registry = Arc::new(LocalAdminRegistry::default());
    registry
        .register_test_deployment(&HostLaunchSpec {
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
        })
        .await?;
    let placements = TestOwnership::default();
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        ActorJwtVerifier::for_scope(
            issuer.verifier_keys_json()?,
            "issuer",
            "authority",
            ActorTokenPurpose::ControlPlane,
            Duration::from_secs(60),
        )?,
        registry,
        issuer.clone(),
        Arc::new(Provisioner(route.clone())),
    );
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    let target = service
        .resolve_actor_route(&actor, None, None, None, None)
        .await?;
    assert_eq!(target.route, route);
    assert_eq!(target.owner_epoch, 1);
    let recorded = async {
        loop {
            let owner = placements
                .ownerships
                .get_owner(&actor.storage_key())
                .await?
                .unwrap();
            if owner.lease.route == route {
                return anyhow::Ok(owner);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let owner = tokio::time::timeout(Duration::from_secs(5), recorded).await??;
    assert_eq!(owner.owner_epoch, 1);
    let ownership_reads = placements.reads();
    let warm = service
        .resolve_actor_route(&actor, None, None, None, None)
        .await?;
    assert_eq!(warm.host_state, crate::request_tracking::HostState::Warm);
    assert_eq!(
        placements.reads(),
        ownership_reads,
        "warm routing must not read ownership"
    );
    assert_eq!(
        requests.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "readiness must eliminate the extra activation RPC"
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn deploying_replaces_running_hosts_even_when_configuration_is_unchanged() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "invocation",
        ActorTokenPurpose::Invocation,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    let admin = super::super::admin::AdminService::new(
        Some("admin-token".into()),
        registry.clone(),
        issuer.clone(),
    )?;
    let (retired_tx, mut retired_rx) = tokio::sync::mpsc::unbounded_channel();
    let provisioner = Arc::new(FakeRetiringProvisioner {
        retired: retired_tx,
        fail: std::sync::atomic::AtomicBool::new(true),
    });
    let service = ControlPlaneService::new(
        TestOwnership::default().ownerships,
        auth,
        registry,
        issuer,
        provisioner.clone(),
    );
    let first = HostLaunchSpec {
        image_policy: Default::default(),
        organization_id: "org-test".into(),
        sandboxes: Default::default(),
        project_id: "default".into(),
        source: None,
        code_snapshot: None,
        image_ref: "image-1".into(),
        working_directory: "/workspace".into(),
        actor_entrypoint: None,
        secret_refs: vec![],
    };
    let mut replacement = first.clone();

    replacement.image_ref = "image-2".into();

    assert!(
        service
            .register_deployment(
                &admin,
                admin.lock_deployment("default").await?.as_mut(),
                &first,
                None,
                Default::default()
            )
            .await?
    );
    assert!(retired_rx.try_recv().is_err());
    assert!(
        service
            .register_deployment(
                &admin,
                admin.lock_deployment("default").await?.as_mut(),
                &replacement,
                None,
                Default::default()
            )
            .await
            .is_err()
    );
    assert_eq!(
        admin.current_deployment("default").await?,
        Some(first.clone())
    );
    assert_eq!(
        retired_rx.recv().await,
        Some((
            first.clone(),
            super::super::regions::ALL
                .iter()
                .map(|r| (*r).into())
                .collect()
        ))
    );
    provisioner
        .fail
        .store(false, std::sync::atomic::Ordering::Relaxed);
    assert!(
        service
            .register_deployment(
                &admin,
                admin.lock_deployment("default").await?.as_mut(),
                &replacement,
                None,
                Default::default()
            )
            .await?
    );
    assert_eq!(
        retired_rx.recv().await,
        Some((
            first,
            super::super::regions::ALL
                .iter()
                .map(|r| (*r).into())
                .collect()
        ))
    );
    assert_eq!(
        admin.current_deployment("default").await?,
        Some(replacement.clone())
    );
    assert!(
        service
            .register_deployment(
                &admin,
                admin.lock_deployment("default").await?.as_mut(),
                &replacement,
                None,
                Default::default()
            )
            .await?
    );
    assert_eq!(retired_rx.try_recv()?.0, replacement);
    let mut secret_update = replacement.clone();
    secret_update.secret_refs = vec!["project-secrets-updated".into()];
    assert!(
        service
            .register_deployment(
                &admin,
                admin.lock_deployment("default").await?.as_mut(),
                &secret_update,
                None,
                Default::default()
            )
            .await?
    );
    assert_eq!(
        retired_rx.recv().await,
        Some((
            replacement,
            super::super::regions::ALL
                .iter()
                .map(|r| (*r).into())
                .collect()
        ))
    );
    provisioner
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(service.delete_deployment(&admin, "default").await.is_err());
    assert_eq!(
        admin.current_deployment("default").await?,
        Some(secret_update)
    );
    provisioner
        .fail
        .store(false, std::sync::atomic::Ordering::Relaxed);
    assert!(service.delete_deployment(&admin, "default").await?);
    assert_eq!(admin.current_deployment("default").await?, None);
    assert!(!service.delete_deployment(&admin, "default").await?);
    Ok(())
}

#[test]
fn existing_actors_stay_pinned_to_the_assigned_region() -> Result<()> {
    let actor = crate::actor_state::ActorStorageKey::new("object.v1.project.Counter.one");
    let current = ObjectPlacement {
        lease: test_lease(&HostId::new("host.v3.revision.host")),
        object: actor,
        owner: HostId::new("host.v3.revision.host"),
        owner_epoch: 1,
        home_region: "north-america-east".into(),
        state_version: 0,
        state_object: None,
        last_request_id: None,
    };

    assert_eq!(
        select_target_region(None, "north-america-central")?,
        "north-america-central"
    );
    assert_eq!(
        select_target_region(Some(&current), "north-america-west")?,
        "north-america-east"
    );
    for (reported, expected) in [
        ("canada", "canada"),
        ("northamerica-northeast1", "canada"),
        ("northamerica-northeast1-b", "canada"),
        ("northamerica-northeast2", "canada"),
        ("northamerica-northeast2-a", "canada"),
        ("us-east-1", "north-america-east"),
        ("us-west-2", "north-america-west"),
        ("us-central1", "north-america-central"),
        ("us-central1-a", "north-america-central"),
        ("us-ashburn-1", "north-america-east"),
        ("westus3", "north-america-west"),
    ] {
        assert_eq!(select_target_region(None, reported)?, expected);
        assert_eq!(
            select_target_region(Some(&current), reported)?,
            "north-america-east"
        );
    }
    for unsupported in ["", "unknown", "us-east-999", "us-central1-unknown"] {
        assert_eq!(
            select_target_region(None, unsupported)?,
            "north-america-central",
            "{unsupported}"
        );
        assert_eq!(
            select_target_region(Some(&current), unsupported)?,
            "north-america-east"
        );
    }
    Ok(())
}

#[test]
fn execution_regions_do_not_require_separate_buckets() -> Result<()> {
    assert_eq!(
        select_target_region(None, "southcentralus")?,
        "north-america-south"
    );
    assert_eq!(select_target_region(None, "europe-west")?, "europe-west");
    Ok(())
}

#[tokio::test]
async fn sandbox_regions_constrain_new_and_existing_actors() -> Result<()> {
    for (existing, assigned, failures, succeeds, attempts) in [
        (None, None, vec![], true, 1),
        (None, Some("canada"), vec![], true, 1),
        (None, Some("europe-west"), vec![], true, 1),
        (Some("canada"), None, vec![], true, 1),
        (Some("europe-west"), None, vec![], false, 0),
        (None, None, vec!["north-america-east"], true, 2),
        (None, None, vec!["north-america-east", "canada"], false, 2),
        (Some("canada"), None, vec!["canada"], false, 1),
    ] {
        let issuer = test_issuer()?;
        let auth = ActorJwtVerifier::for_scope(
            issuer.verifier_keys_json()?,
            "issuer",
            "invocation",
            ActorTokenPurpose::Invocation,
            Duration::from_secs(60),
        )?;
        let registry = Arc::new(LocalAdminRegistry::default());
        let spec: HostLaunchSpec = serde_json::from_value(serde_json::json!({
            "projectId":"default", "organizationId":"org-test", "imageRef":"image", "workingDirectory":"/app", "secretRefs":[],
            "sandboxes":{"Counter":{"regions":["canada","north-america-east"]}}
        }))?;
        registry.register_test_deployment(&spec).await?;
        let placements = TestOwnership::default();
        let actor = ActorKey {
            project_id: "default".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        };
        if let Some(region) = existing {
            placements.set_owner(
                &actor.storage_key(),
                HostLease {
                    expires_at_ms: 0,
                    ..test_lease(&HostId::new("old-host"))
                },
                region,
            )?;
        }
        let provisioner = Arc::new(FakeRoutingProvisioner {
            failed_regions: failures,
            calls: Mutex::new(vec![]),
        });
        let mut service = ControlPlaneService::new(
            placements.ownerships.clone(),
            auth,
            registry,
            issuer,
            provisioner.clone(),
        );
        service.region = Some("north-america-east".into());
        let result = service
            .route_actor(
                &actor,
                "north-america-east",
                assigned,
                None,
                None,
                far_deadline(),
            )
            .await;
        assert_eq!(
            result.is_ok(),
            succeeds,
            "existing={existing:?}, assigned={assigned:?}"
        );
        let calls = provisioner.calls.lock().unwrap();
        assert_eq!(calls.len(), attempts);
        assert!(
            calls
                .iter()
                .all(|region| ["canada", "north-america-east"].contains(&region.as_str()))
        );
        if succeeds {
            if let Some(region) = existing.or(assigned.filter(|region| *region != "europe-west")) {
                assert_eq!(calls[0], region);
            }
        }
    }
    Ok(())
}

#[test]
fn sandbox_resources_override_only_the_configured_fields() -> Result<()> {
    let provider = Arc::new(crate::sandbox::testing::UnusedSandboxProvider);
    let provisioner = SandboxHostProvisioner::new(
        provider,
        HostSandboxRuntimeConfig {
            otlp_endpoint: None,
            control_plane_url: "http://control".into(),
            jwt_issuer: "issuer".into(),
            invocation_jwt_audience: "invocation".into(),
            host_idle_timeout_ms: 10_000,
        },
        test_issuer()?,
        None,
    )
    .with_default_resources(crate::sandbox::ResourceLimits {
        cpu_millis: 4000,
        cpu_limit_millis: None,
        memory_mib: 8192,
        memory_limit_mib: Some(8192),
    });
    let spec: HostLaunchSpec = serde_json::from_value(serde_json::json!({
        "projectId":"default", "organizationId":"org-test", "imageRef":"image", "workingDirectory":"/app", "secretRefs":[],
        "sandboxes":{"Counter":{"cpu":2.5,"idleTimeoutMs":60000},"Room":{"memoryMiB":4096}}
    }))?;
    for (actor_name, cpu_millis, memory_mib) in [
        ("Counter", 2500, 8192),
        ("Room", 4000, 4096),
        ("Plain", 4000, 8192),
    ] {
        let actor = ActorKey {
            project_id: "default".into(),
            actor_name: actor_name.into(),
            actor_id: "one".into(),
        };
        let request = provisioner.request(
            &spec,
            "canada",
            &actor,
            &crate::ownership::testing::new_claim(&actor, &spec.host_config_key()),
        )?;
        assert_eq!(
            request.resources,
            crate::sandbox::ResourceLimits {
                cpu_millis,
                cpu_limit_millis: None,
                memory_mib,
                memory_limit_mib: Some(8192),
            }
        );
        assert_eq!(
            request.host_idle_timeout_ms,
            if actor_name == "Counter" {
                60_000
            } else {
                10_000
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_pending_claim_routes_to_its_host_once_ready() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "invocation",
        ActorTokenPurpose::Invocation,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    let spec = HostLaunchSpec {
        image_policy: Default::default(),
        organization_id: "org-test".into(),
        sandboxes: Default::default(),
        project_id: "default".into(),
        source: None,
        image_ref: "im-runtime".into(),
        code_snapshot: Some(crate::sandbox::testing::code_artifact(1)),
        working_directory: "/customer".into(),
        actor_entrypoint: None,
        secret_refs: vec![],
    };
    registry.register_test_deployment(&spec).await?;
    let placements = TestOwnership::default();
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    let claimed = placements
        .ownerships
        .claim(
            &actor,
            &HostId::new(format!("host.v3.{}.winner", spec.host_config_key())),
            "winner",
            "north-america-east",
            None,
        )
        .await?;
    let crate::ownership::Claim::Won(claim) = claimed else {
        anyhow::bail!("the first claim must win");
    };
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        auth,
        registry,
        issuer,
        Arc::new(UnavailableProvisioner),
    );
    let ready = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        placements.adopt(&claim, "https://winner.example.com").await
    };
    let (target, ready) = tokio::join!(
        service.route_actor_when_ready(&actor, "north-america-east", None, None, None),
        ready
    );
    ready?;
    assert_eq!(target?.placement.lease.route, "https://winner.example.com");
    Ok(())
}

#[derive(Default)]
struct DeferredRetirement(std::sync::atomic::AtomicBool);

#[async_trait]
impl HostProvisioner for DeferredRetirement {
    async fn prepare_deployment(
        &self,
        source: &HostLaunchSpec,
        _previous: Option<&HostLaunchSpec>,
        _region: &str,
    ) -> Result<(
        HostLaunchSpec,
        Option<crate::control_plane::contracts::PublicActorContract>,
    )> {
        Ok((source.clone(), None))
    }

    async fn retirement_deferred(&self, _host: &HostId) -> Result<bool> {
        Ok(!self.0.load(std::sync::atomic::Ordering::Relaxed))
    }

    async fn ensure_actor_host(
        &self,
        _spec: &HostLaunchSpec,
        _region: &str,
        _actor: &ActorKey,
        _claim: &crate::ownership::ActorClaim,
        _node: Option<&str>,
        _: Option<&crate::sandbox::assignment::InitialOperation>,
    ) -> Result<(HostLease, u64, Option<crate::payload::JsonText>)> {
        anyhow::bail!("host creation is outside this test")
    }

    async fn terminate_hosts(
        &self,
        _spec: &HostLaunchSpec,
        _regions: &[String],
    ) -> Result<HostTermination> {
        anyhow::bail!("host termination is outside this test")
    }
}

#[tokio::test]
async fn an_actor_on_replaced_code_keeps_its_host_until_that_host_retires() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "invocation",
        ActorTokenPurpose::Invocation,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    let previous = HostLaunchSpec {
        image_policy: Default::default(),
        organization_id: "org-test".into(),
        sandboxes: Default::default(),
        project_id: "default".into(),
        source: None,
        image_ref: "im-runtime".into(),
        code_snapshot: Some(crate::sandbox::testing::code_artifact(1)),
        working_directory: "/customer".into(),
        actor_entrypoint: None,
        secret_refs: vec![],
    };
    let current = HostLaunchSpec {
        code_snapshot: Some(crate::sandbox::testing::code_artifact(2)),
        ..previous.clone()
    };
    registry.register_test_deployment(&current).await?;
    let placements = TestOwnership::default();
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    let crate::ownership::Claim::Won(claim) = placements
        .ownerships
        .claim(
            &actor,
            &HostId::new(format!("host.v3.{}.old", previous.host_config_key())),
            "old",
            "north-america-east",
            None,
        )
        .await?
    else {
        anyhow::bail!("the first claim must win");
    };
    placements.adopt(&claim, "https://old.example.com").await?;
    let provisioner = Arc::new(DeferredRetirement::default());
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        auth,
        registry,
        issuer,
        provisioner.clone(),
    );

    let routed = service
        .route_actor(
            &actor,
            "north-america-east",
            None,
            None,
            None,
            far_deadline(),
        )
        .await?;
    assert_eq!(routed.placement.lease.route, "https://old.example.com");
    assert_eq!(routed.host_config_key, previous.host_config_key());

    provisioner
        .0
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let waiting = service
        .route_actor(
            &actor,
            "north-america-east",
            None,
            None,
            None,
            far_deadline(),
        )
        .await;
    assert!(waiting.is_err_and(|error| error.is::<OwnershipHeld>()));
    Ok(())
}

fn far_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + super::super::CONTROL_PLANE_REQUEST_TIMEOUT
}

#[derive(Default)]
struct StalledProvisioner {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait]
impl HostProvisioner for StalledProvisioner {
    async fn prepare_deployment(
        &self,
        source: &HostLaunchSpec,
        _previous: Option<&HostLaunchSpec>,
        _region: &str,
    ) -> Result<(
        HostLaunchSpec,
        Option<crate::control_plane::contracts::PublicActorContract>,
    )> {
        Ok((source.clone(), None))
    }

    async fn wait_ready(&self, _host: &HostId) -> Result<()> {
        std::future::pending().await
    }

    async fn ensure_actor_host(
        &self,
        _spec: &HostLaunchSpec,
        _region: &str,
        _actor: &ActorKey,
        _claim: &crate::ownership::ActorClaim,
        _node: Option<&str>,
        _: Option<&crate::sandbox::assignment::InitialOperation>,
    ) -> Result<(HostLease, u64, Option<crate::payload::JsonText>)> {
        self.entered.notify_one();
        self.release.notified().await;
        Err(anyhow::anyhow!("no spare sandbox").context(Unassigned))
    }

    async fn terminate_hosts(
        &self,
        _spec: &HostLaunchSpec,
        _regions: &[String],
    ) -> Result<HostTermination> {
        unreachable!()
    }
}

async fn stalled_service(
    placements: &TestOwnership,
) -> Result<(
    ControlPlaneService,
    Arc<StalledProvisioner>,
    ActorKey,
    HostLaunchSpec,
)> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "invocation",
        ActorTokenPurpose::Invocation,
        Duration::from_secs(60),
    )?;
    let spec = HostLaunchSpec {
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
    };
    let registry = Arc::new(LocalAdminRegistry::default());
    registry.register_test_deployment(&spec).await?;
    let provisioner = Arc::new(StalledProvisioner::default());
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        auth,
        registry,
        issuer,
        provisioner.clone(),
    );
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    Ok((service, provisioner, actor, spec))
}

#[tokio::test]
async fn a_host_start_finishes_after_its_caller_stops_waiting() -> Result<()> {
    let placements = TestOwnership::default();
    let (service, provisioner, actor, spec) = stalled_service(&placements).await?;

    tokio::select! {
        _ = service.route_actor(&actor, "north-america-east", None, None, None, far_deadline()) => {
            anyhow::bail!("the host start must stall")
        }
        _ = provisioner.entered.notified() => {}
    }
    provisioner.release.notify_one();

    let next = HostId::new(format!("host.v3.{}.next", spec.host_config_key()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let claim = placements
                .ownerships
                .claim(&actor, &next, "next", "north-america-east", None)
                .await?;
            if matches!(claim, crate::ownership::Claim::Won(_)) {
                return anyhow::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("the abandoned start must give its claim back")??;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_stops_waiting_for_a_starting_host_at_its_deadline() -> Result<()> {
    let placements = TestOwnership::default();
    let (service, _, actor, spec) = stalled_service(&placements).await?;
    let starting = HostId::new(format!("host.v3.{}.starting", spec.host_config_key()));
    let crate::ownership::Claim::Won(claim) = placements
        .ownerships
        .claim(&actor, &starting, "starting", "north-america-east", None)
        .await?
    else {
        anyhow::bail!("the first claim must win");
    };
    placements
        .adopt(&claim, "https://starting.example.com")
        .await?;

    let started = tokio::time::Instant::now();
    let failed = service
        .route_actor_when_ready(&actor, "north-america-east", None, None, None)
        .await
        .err()
        .context("a host that never becomes ready must not hold the request")?;
    assert!(failed.to_string().contains("still starting"));
    assert!(
        started.elapsed() < super::super::CONTROL_PLANE_REQUEST_TIMEOUT + Duration::from_secs(1)
    );
    Ok(())
}

/// Fails every host it starts.
struct FailingProvisioner {
    failure: fn() -> anyhow::Error,
    hosts: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl HostProvisioner for FailingProvisioner {
    async fn prepare_deployment(
        &self,
        source: &HostLaunchSpec,
        _previous: Option<&HostLaunchSpec>,
        _region: &str,
    ) -> Result<(
        HostLaunchSpec,
        Option<crate::control_plane::contracts::PublicActorContract>,
    )> {
        Ok((source.clone(), None))
    }

    async fn ensure_actor_host(
        &self,
        _spec: &HostLaunchSpec,
        _region: &str,
        _actor: &ActorKey,
        _claim: &crate::ownership::ActorClaim,
        _node: Option<&str>,
        _: Option<&crate::sandbox::assignment::InitialOperation>,
    ) -> Result<(HostLease, u64, Option<crate::payload::JsonText>)> {
        self.hosts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err((self.failure)())
    }

    async fn terminate_hosts(
        &self,
        _spec: &HostLaunchSpec,
        _regions: &[String],
    ) -> Result<HostTermination> {
        unreachable!()
    }
}

#[tokio::test]
async fn a_request_starts_few_hosts_for_an_actor_whose_hosts_fail() -> Result<()> {
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await?
        .local_addr()?;
    let unreachable = reqwest::get(format!("http://{closed}")).await.unwrap_err();
    assert!(crate::sandbox::assignment::worth_another_sandbox(
        &anyhow::Error::new(unreachable).context(HostFailed)
    ));

    let declined: fn() -> anyhow::Error = || {
        use crate::sandbox::assignment::{AssignmentDecline, DeclineReason};
        AssignmentDecline::new(DeclineReason::CodeLoadFailed, "Error: boom").into()
    };
    let retired: fn() -> anyhow::Error = || SandboxRetired.into();
    for (failure, hosts) in [(declined, 1), (retired, MAX_HOSTS_PER_REQUEST as usize)] {
        let issuer = test_issuer()?;
        let auth = ActorJwtVerifier::for_scope(
            issuer.verifier_keys_json()?,
            "issuer",
            "invocation",
            ActorTokenPurpose::Invocation,
            Duration::from_secs(60),
        )?;
        let registry = Arc::new(LocalAdminRegistry::default());
        registry
            .register_test_deployment(&HostLaunchSpec {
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
            })
            .await?;
        let placements = TestOwnership::default();
        let actor = ActorKey {
            project_id: "default".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        };
        let provisioner = Arc::new(FailingProvisioner {
            failure,
            hosts: Default::default(),
        });
        let service = ControlPlaneService::new(
            placements.ownerships.clone(),
            auth,
            registry,
            issuer,
            provisioner.clone(),
        );

        let failed = service
            .route_actor_when_ready(&actor, "north-america-east", None, None, None)
            .await
            .err()
            .context("an actor whose hosts fail must not be routed")?;
        assert!(failed.is::<ActorStartFailed>());
        let reply = crate::control_plane::public_api::ApiError::routing(failed).into_outcome();
        assert_eq!(reply["code"], "unavailable");
        let told = (hosts == 1).then_some("Error: boom");
        assert_eq!(reply["details"]["message"].as_str(), told);
        assert_eq!(
            reply["details"]["reason"].as_str(),
            told.map(|_| "code_load_failed")
        );
        assert_eq!(
            provisioner.hosts.load(std::sync::atomic::Ordering::SeqCst),
            hosts
        );
    }
    Ok(())
}

/// Fails every host for want of its project's secrets.
#[derive(Default)]
struct SecretlessProvisioner {
    hosts: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl HostProvisioner for SecretlessProvisioner {
    async fn prepare_deployment(
        &self,
        source: &HostLaunchSpec,
        _previous: Option<&HostLaunchSpec>,
        _region: &str,
    ) -> Result<(
        HostLaunchSpec,
        Option<crate::control_plane::contracts::PublicActorContract>,
    )> {
        Ok((source.clone(), None))
    }

    async fn ensure_actor_host(
        &self,
        _spec: &HostLaunchSpec,
        _region: &str,
        _actor: &ActorKey,
        _claim: &crate::ownership::ActorClaim,
        _node: Option<&str>,
        _: Option<&crate::sandbox::assignment::InitialOperation>,
    ) -> Result<(HostLease, u64, Option<crate::payload::JsonText>)> {
        self.hosts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(anyhow::Error::new(SecretsUnavailable).context(Unassigned))
    }

    async fn terminate_hosts(
        &self,
        _spec: &HostLaunchSpec,
        _regions: &[String],
    ) -> Result<HostTermination> {
        unreachable!()
    }
}

#[tokio::test]
async fn a_wake_without_its_secrets_fails_at_once_and_keeps_no_claim() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "invocation",
        ActorTokenPurpose::Invocation,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    registry
        .register_test_deployment(&HostLaunchSpec {
            image_policy: Default::default(),
            organization_id: "org-test".into(),
            sandboxes: Default::default(),
            project_id: "default".into(),
            source: None,
            code_snapshot: None,
            image_ref: "image".into(),
            working_directory: "/app".into(),
            actor_entrypoint: None,
            secret_refs: vec!["revision".into()],
        })
        .await?;
    let placements = TestOwnership::default();
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    let provisioner = Arc::new(SecretlessProvisioner::default());
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        auth,
        registry,
        issuer,
        provisioner.clone(),
    );

    for _ in 0..2 {
        let failed = service
            .route_actor_when_ready(&actor, "north-america-east", None, None, None)
            .await
            .err()
            .context("a wake without secrets must fail")?;
        assert!(failed.is::<SecretsUnavailable>());
        let reply = crate::control_plane::public_api::ApiError::routing(failed).into_outcome();
        assert_eq!(reply["code"], "secrets_unavailable");
    }

    assert_eq!(
        provisioner.hosts.load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    Ok(())
}

struct FakeRoutingProvisioner {
    failed_regions: Vec<&'static str>,
    calls: Mutex<Vec<String>>,
}

#[async_trait]
impl HostProvisioner for FakeRoutingProvisioner {
    async fn prepare_deployment(
        &self,
        source: &HostLaunchSpec,
        _previous: Option<&HostLaunchSpec>,
        _region: &str,
    ) -> Result<(
        HostLaunchSpec,
        Option<crate::control_plane::contracts::PublicActorContract>,
    )> {
        Ok((source.clone(), None))
    }

    async fn ensure_actor_host(
        &self,
        _spec: &HostLaunchSpec,
        region: &str,
        _actor: &ActorKey,
        claim: &crate::ownership::ActorClaim,
        _node: Option<&str>,
        _: Option<&crate::sandbox::assignment::InitialOperation>,
    ) -> Result<(HostLease, u64, Option<crate::payload::JsonText>)> {
        self.calls.lock().unwrap().push(region.to_owned());
        if self.failed_regions.contains(&region) {
            return Err(anyhow::anyhow!("host unavailable in {region}").context(Unassigned));
        }
        Ok((
            crate::ownership::testing::ready_lease(claim, "https://host.example.com"),
            claim.record.epoch,
            None,
        ))
    }

    async fn terminate_hosts(
        &self,
        _spec: &HostLaunchSpec,
        _regions: &[String],
    ) -> Result<HostTermination> {
        unreachable!()
    }
}

#[tokio::test]
async fn provisioning_never_changes_the_assigned_region() -> Result<()> {
    let central = "north-america-central";
    let south = "north-america-south";
    for (failed_regions, existing, reported, expected_region, expected_calls) in [
        (vec![], false, "southcentralus", Some(south), vec![south]),
        (
            vec![],
            false,
            "eu-west-1",
            Some("europe-west"),
            vec!["europe-west"],
        ),
        (
            vec![],
            false,
            "unmapped-region",
            Some(central),
            vec![central],
        ),
        (vec![south], false, "southcentralus", None, vec![south]),
        (vec![south], true, "eastus", None, vec![south]),
        (
            vec![south, central],
            false,
            "southcentralus",
            None,
            vec![south],
        ),
        (vec![central], false, "unmapped-region", None, vec![central]),
    ] {
        let issuer = test_issuer()?;
        let auth = ActorJwtVerifier::for_scope(
            issuer.verifier_keys_json()?,
            "issuer",
            "invocation",
            ActorTokenPurpose::Invocation,
            Duration::from_secs(60),
        )?;
        let registry = Arc::new(LocalAdminRegistry::default());
        registry
            .register_test_deployment(&HostLaunchSpec {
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
            })
            .await?;
        let placements = TestOwnership::default();
        let actor = ActorKey {
            project_id: "default".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        };
        if existing {
            placements.set_owner(
                &actor.storage_key(),
                HostLease {
                    expires_at_ms: 0,
                    ..test_lease(&HostId::new("old-host"))
                },
                south,
            )?;
        }
        let before = placements
            .ownerships
            .get_owner(&actor.storage_key())
            .await?;
        let provisioner = Arc::new(FakeRoutingProvisioner {
            failed_regions,
            calls: Mutex::new(vec![]),
        });
        let service = ControlPlaneService::new(
            placements.ownerships.clone(),
            auth,
            registry.clone(),
            issuer,
            provisioner.clone(),
        );
        let spec = registry.launch_spec("default").await?.unwrap();
        let result = service
            .ensure_actor_host(
                &ActorKey {
                    project_id: "default".into(),
                    actor_name: "Counter".into(),
                    actor_id: "one".into(),
                },
                &spec,
                before.as_ref(),
                &select_target_region(before.as_ref(), reported)?,
                None,
                None,
            )
            .await;
        assert_eq!(*provisioner.calls.lock().unwrap(), expected_calls);
        if let Some(region) = expected_region {
            let selected = result?;
            assert_eq!(selected.placement.home_region, region);
        } else {
            assert!(result.is_err());
            if expected_calls.len() == 2 {
                let error = format!("{:#}", result.err().unwrap());
                assert!(error.contains(south) && error.contains(central), "{error}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn application_credentials_work_without_postgres() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "authority",
        ActorTokenPurpose::ControlPlane,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    registry
        .register_test_deployment(&HostLaunchSpec {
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
        })
        .await?;
    let database = crate::postgres::PostgresDatabase::lazy(
        "postgresql://localhost:1/unavailable?sslmode=disable&connect_timeout=1",
    )?;
    let admin = AdminService::new(
        Some("api-key".into()),
        Arc::new(super::super::admin::PostgresAdminRegistry::from_database(
            database,
        )),
        issuer.clone(),
    )?;
    let placements = TestOwnership::default();
    let host_id = fixture_host("fixture");
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Room".into(),
        actor_id: "lobby".into(),
    };
    placements.set_owner(
        &actor.storage_key(),
        test_lease(&host_id),
        "north-america-east",
    )?;
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        auth,
        registry,
        issuer.clone(),
        Arc::new(FakeRoutingProvisioner {
            failed_regions: vec![],
            calls: Mutex::new(vec![]),
        }),
    );
    let routes = super::super::public_api::router(with_socket_gateway(service).await?, admin);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async { axum::serve(listener, routes).await });
    let client = reqwest::Client::new();
    let requests = [(
        "actors/Room/lobby/find-websocket",
        serde_json::json!({"metadata":{"userId":"trusted"}}),
    )];
    for (path, body) in requests {
        let response = client
            .post(format!("{origin}/v1/projects/default/{path}"))
            .bearer_auth("api-key")
            .json(&body)
            .send()
            .await?;
        let status = response.status();
        let issued: serde_json::Value = response.json().await?;
        assert!(status.is_success(), "{path}: {status} {issued}");
        let mut url = reqwest::Url::parse(issued["websocketUrl"].as_str().unwrap())?;
        let key = url
            .query_pairs()
            .find(|(name, _)| name == "key")
            .unwrap()
            .1
            .into_owned();
        url.set_query(None);
        assert_eq!(url.as_str(), "wss://gateway.example.com/v1/socket");
        let ticket = issuer.verify_socket(&key)?;
        assert_eq!(ticket.actor.actor_id, "lobby");
        assert_eq!(ticket.metadata, body["metadata"]);
        assert_eq!(issued["homeRegion"], FALLBACK_REGION);
        assert!(issued.get("key").is_none());
    }
    assert_eq!(
        client
            .get(format!("{origin}/v1/projects/default/deployment"))
            .bearer_auth("api-key")
            .send()
            .await?
            .status(),
        reqwest::StatusCode::INTERNAL_SERVER_ERROR
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn socket_ticket_issuance_requires_api_key_and_cannot_delegate_backend_access() -> Result<()>
{
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "authority",
        ActorTokenPurpose::ControlPlane,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    let admin = AdminService::new(Some("api-key".into()), registry.clone(), issuer.clone())?;
    let placements = TestOwnership::default();
    let host_id = HostId::new(format!(
        "host.v3.{}.fixture",
        HostLaunchSpec {
            image_policy: Default::default(),
            organization_id: "org-test".into(),
            sandboxes: Default::default(),
            project_id: "default".into(),
            source: None,
            image_ref: "im-runtime".into(),
            code_snapshot: Some(crate::sandbox::testing::code_artifact(1)),
            working_directory: "/customer".into(),
            actor_entrypoint: None,
            secret_refs: vec![]
        }
        .host_config_key()
    ));
    let actor = ActorKey {
        project_id: "default".into(),
        actor_name: "Room".into(),
        actor_id: "lobby".into(),
    };
    placements.set_owner(
        &actor.storage_key(),
        test_lease(&host_id),
        "north-america-east",
    )?;
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        auth,
        registry,
        issuer.clone(),
        Arc::new(FakeRoutingProvisioner {
            failed_regions: vec![],
            calls: Mutex::new(vec![]),
        }),
    );
    let routes = super::super::public_api::router(with_socket_gateway(service).await?, admin);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async { axum::serve(listener, routes).await });
    let client = reqwest::Client::new();
    let url = format!("{origin}/v1/projects/default/actors/Room/lobby/find-websocket");
    let body =
        serde_json::json!({"metadata":{"userId":"trusted"},"homeRegion":"north-america-east"});
    let host_token = issuer
        .issue_host(
            "org-test",
            &fixture_host("fixture"),
            &uuid::Uuid::new_v4().to_string(),
            "v1",
            "north-america-east",
            &actor,
        )?
        .token;
    for credential in ["", "wrong", &host_token] {
        assert_eq!(
            client
                .post(&url)
                .bearer_auth(credential)
                .json(&body)
                .send()
                .await?
                .status(),
            reqwest::StatusCode::UNAUTHORIZED
        );
    }
    client
        .put(format!("{origin}/v1/projects/default/deployment"))
        .bearer_auth("api-key")
        .json(
            &serde_json::json!({"organizationId": "org-test", "localSource": local_document("a")}),
        )
        .send()
        .await?
        .error_for_status()?;
    let issued = client
        .post(&url)
        .bearer_auth("api-key")
        .json(&body)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(issued.headers().get("cache-control").unwrap(), "no-store");
    let issued: serde_json::Value = issued.json().await?;
    let socket_url = reqwest::Url::parse(issued["websocketUrl"].as_str().unwrap())?;
    let key = socket_url
        .query_pairs()
        .find(|(name, _)| name == "key")
        .unwrap()
        .1
        .into_owned();
    assert_eq!(socket_url.scheme(), "wss");
    assert_eq!(socket_url.host_str(), Some("gateway.example.com"));
    assert_eq!(socket_url.path(), "/v1/socket");
    assert_eq!(
        socket_url.query_pairs().collect::<Vec<_>>(),
        vec![("key".into(), key.as_str().into())]
    );
    assert_ne!(key, "api-key");
    assert_eq!(
        client
            .post(&url)
            .bearer_auth(&key)
            .json(&body)
            .send()
            .await?
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(format!(
                "{origin}/v1/projects/default/actors/Room/lobby/find-actor"
            ))
            .bearer_auth(&key)
            .json(&serde_json::json!({}))
            .send()
            .await?
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn actor_discovery_authenticates_and_validates_each_request_contract() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "authority",
        ActorTokenPurpose::ControlPlane,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    let admin = AdminService::new(Some("api-key".into()), registry.clone(), issuer.clone())?;
    let placements = TestOwnership::default();
    {
        let host = HostId::new(format!(
            "host.v3.{}.fixture",
            HostLaunchSpec {
                image_policy: Default::default(),
                organization_id: "org-test".into(),
                sandboxes: Default::default(),
                project_id: "default".into(),
                source: None,
                image_ref: "im-runtime".into(),
                code_snapshot: Some(crate::sandbox::testing::code_artifact(1)),
                working_directory: "/customer".into(),
                actor_entrypoint: None,
                secret_refs: vec![]
            }
            .host_config_key()
        ));
        let actor = ActorKey {
            project_id: "default".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        };
        placements.set_owner(
            &actor.storage_key(),
            HostLease {
                expires_at_ms: 0,
                ..test_lease(&host)
            },
            "north-america-east",
        )?;
    }
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        auth,
        registry,
        issuer.clone(),
        Arc::new(FakeRoutingProvisioner {
            failed_regions: vec![],
            calls: Mutex::new(vec![]),
        }),
    );
    let routes = super::super::public_api::router(service, admin);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async { axum::serve(listener, routes).await });
    let client = reqwest::Client::new();
    let deployment =
        serde_json::json!({"organizationId": "org-test", "localSource": local_document("a")});
    let registered = client
        .put(format!("{origin}/v1/projects/default/deployment"))
        .bearer_auth("api-key")
        .json(&deployment)
        .send()
        .await?;
    assert_eq!(registered.status(), reqwest::StatusCode::OK);
    for url in ["find-actor", "find-websocket"]
        .map(|suffix| format!("{origin}/v1/projects/default/actors/Counter/one/{suffix}"))
        .into_iter()
        .chain([format!("{origin}/internal/socket-events")])
    {
        for key in ["", "wrong-key"] {
            assert_eq!(
                client
                    .post(&url)
                    .bearer_auth(key)
                    .json(&serde_json::json!({"effects":[]}))
                    .send()
                    .await?
                    .status(),
                reqwest::StatusCode::UNAUTHORIZED
            );
        }
    }
    let response = client
        .post(format!(
            "{origin}/v1/projects/default/actors/Counter/one/find-actor"
        ))
        .bearer_auth("api-key")
        .json(&serde_json::json!({}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
    let target: serde_json::Value = response.json().await?;
    assert_eq!(
        target,
        serde_json::json!({"homeRegion":"north-america-east"})
    );
    for (suffix, body) in [
        ("find-actor", serde_json::json!({"metadata":{}})),
        ("find-actor", serde_json::json!({"homeRegion":42})),
        ("find-websocket", serde_json::json!({})),
        (
            "find-websocket",
            serde_json::json!({"metadata":{},"unknown":true}),
        ),
    ] {
        let reply = client
            .post(format!(
                "{origin}/v1/projects/default/actors/Counter/one/{suffix}"
            ))
            .bearer_auth("api-key")
            .json(&body)
            .send()
            .await?;
        assert_eq!(reply.status(), reqwest::StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            reply.json::<serde_json::Value>().await?["error"]["code"],
            "invalid_request"
        );
    }
    server.abort();
    Ok(())
}

#[tokio::test]
async fn deployment_reads_and_deletion_require_the_api_key() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "authority",
        ActorTokenPurpose::ControlPlane,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    let admin = AdminService::new(Some("api-key".into()), registry.clone(), issuer.clone())?;
    admin
        .register_test_deployment(&HostLaunchSpec {
            image_policy: Default::default(),
            organization_id: "org-test".into(),
            sandboxes: Default::default(),
            project_id: "default".into(),
            source: Some(super::super::admin::DeploymentSource::Local(
                serde_json::from_value(local_document("a"))?,
            )),
            code_snapshot: None,
            image_ref: "image-1".into(),
            working_directory: "/workspace".into(),
            actor_entrypoint: None,
            secret_refs: vec![],
        })
        .await?;
    let (retired, _retired_rx) = tokio::sync::mpsc::unbounded_channel();
    let service = ControlPlaneService::new(
        TestOwnership::default().ownerships,
        auth,
        registry,
        issuer,
        Arc::new(FakeRetiringProvisioner {
            retired,
            fail: std::sync::atomic::AtomicBool::new(false),
        }),
    );
    let routes = super::super::public_api::router(service, admin);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async { axum::serve(listener, routes).await });
    let client = reqwest::Client::new();
    let deployment_url = format!("{origin}/v1/projects/default/deployment");
    for method in [reqwest::Method::GET, reqwest::Method::DELETE] {
        assert_eq!(
            client
                .request(method, &deployment_url)
                .send()
                .await?
                .status(),
            reqwest::StatusCode::UNAUTHORIZED
        );
    }
    let deployment: serde_json::Value = client
        .get(&deployment_url)
        .bearer_auth("api-key")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(deployment["localSource"], local_document("a"));
    assert_eq!(deployment["organizationId"], "org-test");
    assert_eq!(deployment["secretRefs"], serde_json::json!([]));
    for changed in [true, false] {
        let reply: serde_json::Value = client
            .delete(&deployment_url)
            .bearer_auth("api-key")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(reply["changed"], changed);
    }
    assert_eq!(
        client
            .get(&deployment_url)
            .bearer_auth("api-key")
            .send()
            .await?
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn contract_api_returns_the_current_deployments_contract() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "authority",
        ActorTokenPurpose::ControlPlane,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    let admin = AdminService::new(Some("api-key".into()), registry.clone(), issuer.clone())?;
    let host_token = issuer
        .issue_host(
            "org-test",
            &HostId::new("host.v3.r1.one"),
            &uuid::Uuid::new_v4().to_string(),
            "r1",
            "us-east",
            &ActorKey {
                project_id: "default".into(),
                actor_name: "Counter".into(),
                actor_id: "one".into(),
            },
        )?
        .token;
    let (retired, _retired_rx) = tokio::sync::mpsc::unbounded_channel();
    let service = ControlPlaneService::new(
        TestOwnership::default().ownerships,
        auth,
        registry,
        issuer,
        Arc::new(FakeRetiringProvisioner {
            retired,
            fail: std::sync::atomic::AtomicBool::new(false),
        }),
    );
    let routes = super::super::public_api::router(service, admin);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async { axum::serve(listener, routes).await });
    let client = reqwest::Client::new();
    for path in ["/v1/projects/default/deployment/contract"] {
        for credential in ["", "wrong", &host_token] {
            assert_eq!(
                client
                    .get(format!("{origin}{path}"))
                    .bearer_auth(credential)
                    .send()
                    .await?
                    .status(),
                reqwest::StatusCode::UNAUTHORIZED
            );
        }
        let response = client
            .get(format!("{origin}{path}"))
            .bearer_auth("api-key")
            .send()
            .await?;
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
        assert_eq!(
            response.json::<serde_json::Value>().await?["error"]["code"],
            "not_found"
        );
    }
    let document: serde_json::Value = serde_json::from_str(include_str!(
        "../../../sdk/tests/fixtures/public-contract.json"
    ))?;
    let mut deployment = serde_json::json!({"organizationId": "org-test", "localSource": local_document("a"), "contract":document});
    for scope in ["/v1/projects/default"] {
        for changed in [true, true] {
            let reply: serde_json::Value = client
                .put(format!("{origin}{scope}/deployment"))
                .bearer_auth("api-key")
                .json(&deployment)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            assert_eq!(reply["changed"], changed);
        }
        let response = client
            .get(format!("{origin}{scope}/deployment/contract"))
            .bearer_auth("api-key")
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(response.headers()["cache-control"], "no-store");
        let reply: serde_json::Value = response.json().await?;
        assert_eq!(reply["contract"], document);
        assert!(
            reply["contractHash"]
                .as_str()
                .unwrap()
                .starts_with("sha256:")
        );
    }
    deployment["contract"] = serde_json::json!({"version":1,"actors":[],"typescript":{"declarations":"export interface ActorTypes {}","dependencies":{}}});
    client
        .put(format!("{origin}/v1/projects/default/deployment"))
        .bearer_auth("api-key")
        .json(&deployment)
        .send()
        .await?
        .error_for_status()?;
    let active: serde_json::Value = client
        .get(format!("{origin}/v1/projects/default/deployment/contract"))
        .bearer_auth("api-key")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(active["contract"]["actors"], serde_json::json!([]));
    deployment["contract"] = serde_json::json!({"version":2,"actors":[]});
    assert_eq!(
        client
            .put(format!("{origin}/v1/projects/default/deployment"))
            .bearer_auth("api-key")
            .json(&deployment)
            .send()
            .await?
            .status(),
        reqwest::StatusCode::BAD_REQUEST
    );
    let unchanged: serde_json::Value = client
        .get(format!("{origin}/v1/projects/default/deployment/contract"))
        .bearer_auth("api-key")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(unchanged, active);
    server.abort();
    Ok(())
}

pub(crate) fn test_issuer() -> Result<ActorJwtIssuer> {
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())?;
    ActorJwtIssuer::from_base64_pkcs8(
        &STANDARD.encode(pkcs8.as_ref()),
        "test-key",
        "issuer",
        "authority",
        "invocation",
        Duration::from_secs(60),
    )
}

#[tokio::test]
async fn project_http_deployments_only_replace_and_retire_their_own_hosts() -> Result<()> {
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "authority",
        ActorTokenPurpose::ControlPlane,
        Duration::from_secs(60),
    )?;
    let registry = Arc::new(LocalAdminRegistry::default());
    let admin = AdminService::new(Some("api-key".into()), registry.clone(), issuer.clone())?;
    let (retired, mut retired_rx) = tokio::sync::mpsc::unbounded_channel();
    let service = ControlPlaneService::new(
        TestOwnership::default().ownerships,
        auth,
        registry,
        issuer,
        Arc::new(FakeRetiringProvisioner {
            retired,
            fail: std::sync::atomic::AtomicBool::new(false),
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let routes = super::super::public_api::router(service, admin);
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });
    let client = reqwest::Client::new();
    let document: serde_json::Value = serde_json::from_str(include_str!(
        "../../../sdk/tests/fixtures/public-contract.json"
    ))?;
    for project in ["team-a", "team-b"] {
        client.put(format!("{origin}/v1/projects/{project}/deployment")).bearer_auth("api-key")
            .json(&serde_json::json!({"organizationId": "org-test", "localSource": local_document(if project == "team-a" { "a" } else { "b" }), "contract":document}))
            .send().await?.error_for_status()?;
    }
    assert!(retired_rx.try_recv().is_err());
    client
        .put(format!("{origin}/v1/projects/team-a/deployment"))
        .bearer_auth("api-key")
        .json(&serde_json::json!({"organizationId": "org-test", "localSource": local_document("c"), "contract":document}))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(retired_rx.try_recv()?.0.project_id, "team-a");
    client
        .delete(format!("{origin}/v1/projects/team-a/deployment"))
        .bearer_auth("api-key")
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(retired_rx.try_recv()?.0.project_id, "team-a");
    assert!(retired_rx.try_recv().is_err());
    let remaining: serde_json::Value = client
        .get(format!("{origin}/v1/projects/team-b/deployment"))
        .bearer_auth("api-key")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(remaining["localSource"], local_document("b"));
    let contract: serde_json::Value = client
        .get(format!("{origin}/v1/projects/team-b/deployment/contract"))
        .bearer_auth("api-key")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(contract["contract"], document);
    assert_eq!(
        client
            .get(format!("{origin}/v1/projects/team-a/deployment/contract"))
            .bearer_auth("api-key")
            .send()
            .await?
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    server.abort();
    Ok(())
}

fn fixture_host(suffix: &str) -> HostId {
    let spec = HostLaunchSpec {
        image_policy: Default::default(),
        organization_id: "org-test".into(),
        sandboxes: Default::default(),
        source: None,
        code_snapshot: None,
        project_id: "default".into(),

        image_ref: "image".into(),
        working_directory: "/app".into(),
        actor_entrypoint: None,
        secret_refs: vec![],
    };
    HostId::new(format!("host.v3.{}.{suffix}", spec.host_config_key()))
}

#[tokio::test]
async fn regional_discovery_allows_omitted_home_region() -> Result<()> {
    for project in ["local", "team-a"] {
        for operation in ["find-actor", "find-websocket"] {
            for existing in [false, true] {
                let issuer = test_issuer()?;
                let auth = ActorJwtVerifier::for_scope(
                    issuer.verifier_keys_json()?,
                    "issuer",
                    "authority",
                    ActorTokenPurpose::ControlPlane,
                    Duration::from_secs(60),
                )?;
                let registry = Arc::new(LocalAdminRegistry::default());
                registry
                    .register_test_deployment(&HostLaunchSpec {
                        image_policy: Default::default(),
                        organization_id: "org-test".into(),
                        sandboxes: Default::default(),
                        project_id: project.into(),
                        source: None,
                        code_snapshot: None,
                        image_ref: "image".into(),
                        working_directory: "/app".into(),
                        actor_entrypoint: None,
                        secret_refs: vec![],
                    })
                    .await?;
                let admin =
                    AdminService::new(Some("api-key".into()), registry.clone(), issuer.clone())?;
                let placements = TestOwnership::default();
                let actor = ActorKey {
                    project_id: project.into(),
                    actor_name: "Room".into(),
                    actor_id: "lobby".into(),
                };
                if existing {
                    placements.set_owner(
                        &actor.storage_key(),
                        HostLease {
                            expires_at_ms: 0,
                            ..test_lease(&HostId::new("old-host"))
                        },
                        "north-america-east",
                    )?;
                }
                let provisioner = Arc::new(FakeRoutingProvisioner {
                    failed_regions: vec![],
                    calls: Mutex::new(vec![]),
                });
                let mut service = ControlPlaneService::new(
                    placements.ownerships.clone(),
                    auth,
                    registry,
                    issuer.clone(),
                    provisioner.clone(),
                );
                service.region = Some("north-america-west".into());
                let routes =
                    super::super::public_api::router(with_socket_gateway(service).await?, admin);
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let url = format!(
                    "http://{}/v1/projects/{project}/actors/Room/lobby/{operation}",
                    listener.local_addr()?
                );
                let server = tokio::spawn(async { axum::serve(listener, routes).await });
                let client = reqwest::Client::new();
                let mut body = serde_json::json!({});
                if operation == "find-websocket" {
                    body["metadata"] = serde_json::json!({"userId":"trusted"});
                }
                let response = client
                    .post(&url)
                    .bearer_auth("api-key")
                    .json(&body)
                    .send()
                    .await?;
                assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
                let status = response.status();
                let grant: serde_json::Value = response.json().await?;
                assert_eq!(
                    status,
                    reqwest::StatusCode::OK,
                    "{operation}, existing={existing}: {grant}"
                );
                let expected_region = if existing && operation == "find-actor" {
                    "north-america-east"
                } else {
                    "north-america-west"
                };
                assert_eq!(grant["homeRegion"], expected_region);
                if operation == "find-actor" {
                    assert_eq!(*provisioner.calls.lock().unwrap(), vec![expected_region]);
                } else {
                    assert!(provisioner.calls.lock().unwrap().is_empty());
                }
                if operation == "find-websocket" {
                    let url = reqwest::Url::parse(grant["websocketUrl"].as_str().unwrap())?;
                    assert_eq!(url.scheme(), "wss");
                    let key = url
                        .query_pairs()
                        .find(|(name, _)| name == "key")
                        .unwrap()
                        .1
                        .into_owned();
                    let ticket = issuer.verify_socket(&key)?;
                    assert_eq!(ticket.region, expected_region);
                    assert_eq!(ticket.actor, actor);
                    assert_eq!(ticket.metadata, body["metadata"]);
                    server.abort();
                    continue;
                }
                for requested in ["north-america-east", "north-america-west"] {
                    body["homeRegion"] = requested.into();
                    let grant: serde_json::Value = client
                        .post(&url)
                        .bearer_auth("api-key")
                        .json(&body)
                        .send()
                        .await?
                        .error_for_status()?
                        .json()
                        .await?;
                    assert_eq!(grant["homeRegion"], expected_region);
                }
                server.abort();
            }
        }
    }
    Ok(())
}

#[path = "invoke.rs"]
mod invoke;

fn local_document(digest: &str) -> serde_json::Value {
    serde_json::json!({"workingDirectory": format!("/project/{digest}"), "actorEntrypoint":"src/actors.ts"})
}

#[test]
fn socket_authorization_uses_actor_scope_without_reading_ownership() -> Result<()> {
    let actor = ActorKey {
        project_id: "p".into(),
        actor_name: "Room".into(),
        actor_id: "one".into(),
    };
    let host = HostId::new("host.v3.test.one");
    let lease = test_lease(&host);
    let principal = ActorPrincipal {
        organization_id: Some("org-test".into()),
        actor: actor.clone(),
        host_id: host,
        session_id: lease.session_id.clone(),
        region: "us-east".into(),
        host_config_key: None,
        invocation: None,
        slot: None,
    };
    let placements = TestOwnership::default();
    placements.set_owner(&actor.storage_key(), lease, &principal.region)?;
    let issuer = test_issuer()?;
    let auth = ActorJwtVerifier::for_scope(
        issuer.verifier_keys_json()?,
        "issuer",
        "authority",
        ActorTokenPurpose::ControlPlane,
        Duration::from_secs(60),
    )?;
    let service = ControlPlaneService::new(
        placements.ownerships.clone(),
        auth,
        Arc::new(LocalAdminRegistry::default()),
        issuer,
        Arc::new(UnavailableProvisioner),
    );
    service.authorize_socket_host(&principal, &actor)?;
    let mut stale = principal.clone();
    stale.session_id = "other-session".into();
    service.authorize_socket_host(&stale, &actor)?;
    assert_eq!(placements.reads(), 0);
    stale.actor.actor_id = "another-actor".into();
    assert!(service.authorize_socket_host(&stale, &actor).is_err());
    Ok(())
}

async fn with_socket_gateway(mut service: ControlPlaneService) -> Result<ControlPlaneService> {
    let origin = "https://gateway.example.com".to_owned();
    let sockets = super::super::socket_gateway::SocketGateway::start(
        super::super::socket_bus::MemorySocketHub::default()
            .join(crate::sockets::DEFAULT_MAX_CONNECTIONS),
        true,
        tokio_util::sync::CancellationToken::new(),
        crate::sandbox::connections::HostConnections::new()?.client,
        Arc::new(crate::platform_events::NoPlatformEvents),
    )?;
    service.gateway = Some(super::super::gateway::Gateway::new(
        &service.host_token_issuer,
        origin,
        sockets,
    )?);
    Ok(service)
}
