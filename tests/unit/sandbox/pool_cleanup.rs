use super::*;
use crate::{host_leases::AbandonedLeases, postgres::testing::with_postgres, sandbox::*};

struct Provider {
    fail: std::sync::atomic::AtomicBool,
    reaped: std::sync::atomic::AtomicUsize,
    pause: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
}

#[async_trait::async_trait]
impl SandboxProvider for Provider {
    async fn stopped_spares(&self, spares: &[SpareHandle]) -> Result<Vec<String>> {
        anyhow::ensure!(
            !self.fail.load(std::sync::atomic::Ordering::SeqCst),
            "API unavailable"
        );
        let pause = self.pause.lock().unwrap().take();
        if let Some((observed, resume)) = pause {
            let _ = observed.send(());
            resume.await?;
        }
        Ok(spares
            .iter()
            .filter(|spare| spare.name.ends_with("-done") || spare.name == "do-actor-evicted")
            .map(|spare| spare.resource_id.clone())
            .collect())
    }
    async fn retire_spare(&self, spare: &SpareHandle) -> Result<()> {
        anyhow::ensure!(spare.name != "do-actor-partitioned", "sandboxd unreachable");
        Ok(())
    }
    fn retirement_proves_stop(&self) -> bool {
        true
    }
    async fn reap_finished(&self) -> Result<()> {
        self.reaped
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
    async fn ensure_host(&self, _: &EnsureHostRequest) -> Result<ActorHostHandle> {
        anyhow::bail!("unexpected assignment")
    }
    async fn terminate_hosts(&self, _: &TerminateHostsRequest) -> Result<HostTermination> {
        anyhow::bail!("unexpected termination")
    }
}

#[tokio::test]
async fn completed_hosts_are_removed_but_live_hosts_and_uncertain_observations_are_retained()
-> Result<()> {
    with_postgres(async |fixture| {
        let provider = Arc::new(Provider {
            fail: true.into(),
            pause: None.into(),
            reaped: 0.into(),
        });
        let pool = SparePool::new(
            PostgresDatabase::connect(&fixture.url).await?,
            provider.clone(),
            PoolConfig {
                otlp_endpoint: None,
                control_plane_url: None,
                kind: SpareKind::Actor,
                fleet_maximum: 0,
                max_starting: 1,
                idle_ttl_seconds: 600,
                refill_interval: Duration::from_secs(1),
                retire_concurrency: 8,
                reap_interval: Duration::from_secs(30),
                pod_reap_interval: Duration::from_secs(1),
                regions: vec![],
                tiers: vec![],
            },
        );
        for name in ["done", "live"] {
            pool.reserve_host(name, name, "revision", None).await?;
            let spare = SpareHandle {
                node: String::new(),
                name: format!("do-actor-{name}"),
                resource_id: format!("sandboxes/do-actor-{name}/{name}-uid"),
                route: "http://host:7101".into(),
                canonical_region: "region".into(),
                control_route: "http://host:7102".into(),
                control_token: "token".into(),
            };
            pool.remember(name, "revision", &spare).await?;
        }
        pool.reserve_host("starting", "starting", "revision", None)
            .await?;
        assert!(pool.forget_stopped().await.is_err());
        assert!(pool.host("done").await?.is_some());
        assert!(pool.host("live").await?.is_some());
        provider
            .fail
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let stop = CancellationToken::new();
        tokio::spawn(pool.clone().run(
            Arc::new(crate::control_plane::admin::LocalAdminRegistry::default()),
            stop.clone(),
        ));
        let result = tokio::time::timeout(Duration::from_secs(3), async {
            while pool.host("done").await?.is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            anyhow::Ok(())
        })
        .await;
        stop.cancel();
        result??;
        assert!(provider.reaped.load(std::sync::atomic::Ordering::SeqCst) > 0);
        pool.forget_stopped().await?;
        assert!(pool.host("done").await?.is_none());
        assert!(pool.host("live").await?.is_some());
        assert_eq!(
            pool.store
                .0
                .query_one("SELECT count(*) FROM durable_actors_spares", &[])
                .await?
                .get::<_, i64>(0),
            2
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn stale_cleanup_observation_cannot_remove_a_replacement_identity() -> Result<()> {
    with_postgres(async |fixture| {
        let (observed, captured) = tokio::sync::oneshot::channel();
        let (resume, paused) = tokio::sync::oneshot::channel();
        let provider = Arc::new(Provider {
            fail: false.into(),
            pause: Some((observed, paused)).into(),
            reaped: 0.into(),
        });
        let pool = SparePool::new(
            PostgresDatabase::connect(&fixture.url).await?,
            provider,
            PoolConfig {
                otlp_endpoint: None,
                control_plane_url: None,
                kind: SpareKind::Actor,
                fleet_maximum: 0,
                max_starting: 1,
                idle_ttl_seconds: 600,
                refill_interval: Duration::from_secs(1),
                retire_concurrency: 8,
                reap_interval: Duration::from_secs(30),
                pod_reap_interval: Duration::from_secs(1),
                regions: vec![],
                tiers: vec![],
            },
        );
        let mut spare = SpareHandle {
            node: String::new(),
            name: "do-actor-done".into(),
            resource_id: "sandboxes/do-actor-done/old-uid".into(),
            route: "http://host:7101".into(),
            canonical_region: "region".into(),
            control_route: "http://host:7102".into(),
            control_token: "token".into(),
        };
        pool.reserve_host("done", "old", "revision", None).await?;
        pool.remember("old", "revision", &spare).await?;
        let cleanup = pool.forget_stopped();
        tokio::pin!(cleanup);
        tokio::select! {
            result = &mut cleanup => panic!("cleanup did not wait for observation: {result:?}"),
            result = captured => result?,
        }
        pool.store
            .0
            .execute(
                "DELETE FROM durable_actors_spares WHERE host_id = 'old'",
                &[],
            )
            .await?;
        pool.reserve_host("done", "new", "revision", None).await?;
        spare.resource_id = "sandboxes/do-actor-done/new-uid".into();
        pool.remember("new", "revision", &spare).await?;
        let _ = resume.send(());
        cleanup.await?;
        assert_eq!(pool.host("new").await?, Some(spare));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn reconciliation_excludes_evicted_spares_from_subsequent_claims() -> Result<()> {
    with_postgres(async |fixture| {
        let provider = Arc::new(Provider { fail: false.into(), pause: None.into(), reaped: 0.into() });
        let pool = SparePool::new(PostgresDatabase::connect(&fixture.url).await?, provider, PoolConfig {
            otlp_endpoint: None,
            control_plane_url: None, kind: SpareKind::Actor, fleet_maximum: 4,
            max_starting: 2, idle_ttl_seconds: 600, refill_interval: Duration::from_secs(1), retire_concurrency: 8, reap_interval: Duration::from_secs(30),
            pod_reap_interval: Duration::from_secs(1), regions: vec![],
            tiers: vec![PoolTier { resources: ResourceLimits::default(), idle: 2 }],
        });
        for name in ["evicted", "warm"] {
            let spare = SpareHandle { node: String::new(),
                name: format!("do-actor-{name}"),
                resource_id: format!("sandboxes/do-actor-{name}/{name}-uid"),
                route: "http://host:7101".into(),
                canonical_region: "region".into(),
                control_route: "http://host:7102".into(),
                control_token: "token".into(),
            };
            pool.store.0.execute("INSERT INTO durable_actors_spares (name, pool_key, status, handle, expires_at) VALUES ($1, 'warm', 'ready', $2, clock_timestamp() + interval '10 minutes')", &[&spare.name, &serde_json::to_string(&spare)?]).await?;
        }
        pool.forget_stopped().await?;
        assert_eq!(pool.store.claim("warm", "next", "revision", None, None).await?.unwrap().name, "do-actor-warm");
        assert!(pool.store.claim("warm", "another", "revision", None, None).await?.is_none());
        Ok(())
    }).await
}

#[derive(Default)]
struct ReleasedLeases(std::sync::Mutex<Vec<(ActorKey, String, String)>>);

#[async_trait::async_trait]
impl AbandonedLeases for ReleasedLeases {
    async fn release(
        &self,
        actor: &ActorKey,
        host: &crate::host::HostId,
        session: Option<&str>,
    ) -> Result<()> {
        let session = session.unwrap_or_default().to_owned();
        let released = (actor.clone(), host.as_str().to_owned(), session);
        self.0.lock().unwrap().push(released);
        Ok(())
    }
}

struct UnreachableLeases;

#[async_trait::async_trait]
impl AbandonedLeases for UnreachableLeases {
    async fn release(&self, _: &ActorKey, _: &crate::host::HostId, _: Option<&str>) -> Result<()> {
        anyhow::bail!("lease store unavailable")
    }
}

async fn leased_pool(url: &str, leases: Arc<dyn AbandonedLeases>) -> Result<Arc<SparePool>> {
    observed_pool(url, leases, false).await
}

async fn observed_pool(
    url: &str,
    leases: Arc<dyn AbandonedLeases>,
    unreachable: bool,
) -> Result<Arc<SparePool>> {
    let provider = Arc::new(Provider {
        fail: unreachable.into(),
        pause: None.into(),
        reaped: 0.into(),
    });
    Ok(SparePool::with_runtime_images(
        PostgresDatabase::connect(url).await?,
        provider,
        PoolConfig {
            otlp_endpoint: None,
            control_plane_url: None,
            kind: SpareKind::Actor,
            fleet_maximum: 0,
            max_starting: 1,
            idle_ttl_seconds: 600,
            refill_interval: Duration::from_secs(1),
            retire_concurrency: 8,
            reap_interval: Duration::from_secs(30),
            pod_reap_interval: Duration::from_secs(1),
            regions: vec![],
            tiers: vec![],
        },
        None,
        Arc::new(crate::platform_events::NoPlatformEvents),
        Some(leases),
    ))
}

fn counter() -> ActorKey {
    ActorKey {
        project_id: "project".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    }
}

fn sandbox(name: &str) -> SpareHandle {
    SpareHandle {
        node: String::new(),
        name: name.into(),
        resource_id: format!("sandboxes/{name}/uid"),
        route: "http://host:7101".into(),
        canonical_region: "region".into(),
        control_route: "http://host:7102".into(),
        control_token: "token".into(),
    }
}

fn sandbox_on(name: &str, node: &str) -> SpareHandle {
    SpareHandle {
        node: node.into(),
        ..sandbox(name)
    }
}

async fn spares(pool: &SparePool) -> Result<i64> {
    let count = "SELECT count(*) FROM durable_actors_spares";
    Ok(pool.store.0.query_one(count, &[]).await?.get(0))
}

#[tokio::test]
async fn a_stopped_hosts_lease_is_released_but_a_stopped_spare_has_none() -> Result<()> {
    with_postgres(async |fixture| {
        let leases = Arc::new(ReleasedLeases::default());
        let pool = leased_pool(&fixture.url, leases.clone()).await?;
        pool.reserve_host("done", "host", "revision", Some(&counter()))
            .await?;
        pool.remember("host", "revision", &sandbox("do-actor-done"))
            .await?;
        pool.store.0.execute(
            "INSERT INTO durable_actors_spares (name, pool_key, status, handle, expires_at) VALUES ('do-actor-evicted', 'warm', 'ready', $1, clock_timestamp() + interval '10 minutes')",
            &[&serde_json::to_string(&sandbox("do-actor-evicted"))?],
        ).await?;
        pool.forget_stopped().await?;
        assert_eq!(
            *leases.0.lock().unwrap(),
            [(counter(), "host".to_owned(), "done".to_owned())]
        );
        assert_eq!(spares(&pool).await?, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_stopped_pool_spares_lease_is_released_though_its_name_has_no_session() -> Result<()> {
    with_postgres(async |fixture| {
        let leases = Arc::new(ReleasedLeases::default());
        let pool = leased_pool(&fixture.url, leases.clone()).await?;
        pool.store.0.execute(
            "INSERT INTO durable_actors_spares (name, pool_key, status, handle, expires_at) VALUES ('vm-done', 'warm', 'ready', $1, clock_timestamp() + interval '10 minutes')",
            &[&serde_json::to_string(&sandbox("vm-done"))?],
        ).await?;
        let spare = pool
            .store
            .claim("warm", "host", "revision", None, Some(&counter()))
            .await?
            .context("claim the warm spare")?;
        pool.remember("host", "revision", &spare).await?;
        pool.forget_stopped().await?;
        assert_eq!(
            *leases.0.lock().unwrap(),
            [(counter(), "host".to_owned(), String::new())]
        );
        assert_eq!(spares(&pool).await?, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_retired_hosts_lease_is_released_when_retirement_proves_it_stopped() -> Result<()> {
    with_postgres(async |fixture| {
        let leases = Arc::new(ReleasedLeases::default());
        let pool = leased_pool(&fixture.url, leases.clone()).await?;
        pool.reserve_host("live", "host", "revision", Some(&counter()))
            .await?;
        pool.remember("host", "revision", &sandbox("do-actor-live"))
            .await?;
        pool.retire_config("revision", "project").await?;
        pool.cleanup().await?;
        assert_eq!(
            *leases.0.lock().unwrap(),
            [(counter(), "host".to_owned(), "live".to_owned())]
        );
        assert_eq!(spares(&pool).await?, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_retired_host_whose_lease_was_not_released_is_retired_again() -> Result<()> {
    with_postgres(async |fixture| {
        let pool = leased_pool(&fixture.url, Arc::new(UnreachableLeases)).await?;
        pool.reserve_host("live", "host", "revision", Some(&counter()))
            .await?;
        pool.remember("host", "revision", &sandbox("do-actor-live"))
            .await?;
        pool.retire_config("revision", "project").await?;
        pool.cleanup().await?;
        assert_eq!(spares(&pool).await?, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_host_whose_stop_failed_keeps_its_lease_and_is_retired_again() -> Result<()> {
    with_postgres(async |fixture| {
        let leases = Arc::new(ReleasedLeases::default());
        let pool = leased_pool(&fixture.url, leases.clone()).await?;
        pool.reserve_host("partitioned", "host", "revision", Some(&counter()))
            .await?;
        pool.remember("host", "revision", &sandbox("do-actor-partitioned"))
            .await?;
        pool.retire_config("revision", "project").await?;
        assert!(pool.cleanup().await.is_err());
        assert!(leases.0.lock().unwrap().is_empty());
        assert_eq!(spares(&pool).await?, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_unreached_hosts_node_is_inspected_at_once() -> Result<()> {
    with_postgres(async |fixture| {
        let leases = Arc::new(ReleasedLeases::default());
        let pool = leased_pool(&fixture.url, leases.clone()).await?;
        for (session, host, node) in [
            ("done", "unreached", "node-a"),
            ("live", "neighbor", "node-a"),
            ("evicted", "elsewhere", "node-b"),
        ] {
            pool.reserve_host(session, host, "revision", Some(&counter()))
                .await?;
            let sandbox = sandbox_on(&format!("do-actor-{session}"), node);
            pool.remember(host, "revision", &sandbox).await?;
        }
        pool.forget_if_stopped("unreached").await?;
        assert_eq!(
            *leases.0.lock().unwrap(),
            [(counter(), "unreached".to_owned(), "done".to_owned())]
        );
        assert_eq!(spares(&pool).await?, 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_unreached_host_keeps_its_lease_while_its_sandboxd_is_unreachable() -> Result<()> {
    with_postgres(async |fixture| {
        let leases = Arc::new(ReleasedLeases::default());
        let pool = observed_pool(&fixture.url, leases.clone(), true).await?;
        pool.reserve_host("done", "unreached", "revision", Some(&counter()))
            .await?;
        pool.remember(
            "unreached",
            "revision",
            &sandbox_on("do-actor-done", "node-a"),
        )
        .await?;
        assert!(pool.forget_if_stopped("unreached").await.is_err());
        assert!(leases.0.lock().unwrap().is_empty());
        assert_eq!(spares(&pool).await?, 1);
        Ok(())
    })
    .await
}
