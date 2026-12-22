use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use moka::future::Cache;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use super::{
    connections::HostConnections,
    remote::{RemoteSandboxProvider, SandboxCluster},
    secrets::SecretResolver,
    *,
};

const READY_FILE: &str = "/tmp/durable-actors-spare-ready";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const API_TIMEOUT: Duration = Duration::from_secs(30);
const READY_POLL_INTERVAL: Duration = Duration::from_millis(5);

#[derive(Clone, Debug)]
pub(crate) struct VersConfig {
    pub api_url: String,
    pub api_key: Option<String>,
    pub regions: BTreeMap<String, String>,
    pub templates: BTreeMap<String, String>,
    pub timeout: Duration,
    /// When enabled (default), boots 1 warm spare per `(image_ref, region)` once, snapshots its
    /// live RAM + Bun runtime via `POST /v1/sandboxes/:id/snapshot`, and wakes all subsequent
    /// cold actors directly from that snapshot (~1-3 ms wake, 0 idle VMs).
    pub snapshot_spares: bool,
}

#[derive(Clone, Debug)]
struct CachedSnapshot {
    snapshot_id: String,
    token: String,
}

pub(crate) async fn provider(
    config: VersConfig,
    secrets: Arc<dyn SecretResolver>,
    connections: HostConnections,
) -> Result<RemoteSandboxProvider> {
    let api_client = reqwest::Client::builder()
        .timeout(API_TIMEOUT)
        .connect_timeout(Duration::from_secs(5))
        .build()
        .context("build vers-vmm HTTP client")?;
    RemoteSandboxProvider::new(
        "vers",
        Arc::new(VersCluster {
            api_client,
            connections: connections.clone(),
            config,
            warm_snapshots: Cache::builder().build(),
        }),
        secrets,
        connections,
    )
}

struct VersCluster {
    api_client: reqwest::Client,
    connections: HostConnections,
    config: VersConfig,
    warm_snapshots: Cache<(String, String), CachedSnapshot>,
}

#[derive(Serialize)]
struct CreateSandboxBody<'a> {
    name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    template: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    command: Vec<&'a str>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    env: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cwd: Option<&'a str>,
    ports: Vec<u16>,
    timeout_secs: u64,
    tags: BTreeMap<String, String>,
}

#[derive(Serialize)]
struct SnapshotSandboxBody<'a> {
    name: &'a str,
    stop: bool,
}

#[derive(Deserialize)]
struct CreateSandboxResponse {
    ok: bool,
    sandbox: Option<VersSandbox>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct SnapshotSandboxResponse {
    ok: bool,
    snapshot: Option<VersSnapshot>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct VersSnapshot {
    id: String,
    #[serde(default)]
    ram_kib: u64,
    #[serde(default)]
    disk_kib: u64,
    #[serde(default)]
    sleep_us: u64,
}

#[derive(Deserialize)]
struct ListSandboxesResponse {
    ok: bool,
    #[serde(default)]
    sandboxes: Vec<VersSandbox>,
}

#[derive(Deserialize)]
struct VersSandbox {
    id: String,
    #[serde(default)]
    state: String,
    #[serde(default)]
    clone_us: u64,
    #[serde(default)]
    ports: HashMap<String, String>,
}

impl VersCluster {
    fn endpoint(&self, path: &str) -> String {
        format!(
            "{}/{}",
            self.config.api_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        )
    }

    fn auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.config.api_key {
            Some(key) if !key.is_empty() => req.bearer_auth(key),
            _ => req,
        }
    }

    fn resolve_template(&self, image_ref: &str) -> Option<&str> {
        if let Some(mapped) = self.config.templates.get(image_ref) {
            return Some(mapped.as_str());
        }
        if image_ref.contains("python")
            && let Some(mapped) = self.config.templates.get("python")
        {
            return Some(mapped.as_str());
        }
        if let Some(mapped) = self.config.templates.get("typescript") {
            return Some(mapped.as_str());
        }
        self.config.templates.get("default").map(String::as_str)
    }

    async fn delete_sandbox(&self, resource_id: &str) -> Result<()> {
        let response = self
            .auth(
                self.api_client
                    .delete(self.endpoint(&format!("v1/sandboxes/{resource_id}"))),
            )
            .send()
            .await
            .context("delete vers-vmm sandbox")?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        response
            .error_for_status()
            .context("vers-vmm sandbox deletion failed")?;
        Ok(())
    }

    async fn wait_for_probe(&self, control_route: &str, path: &str) -> Result<()> {
        let url = format!("{}/{path}", control_route.trim_end_matches('/'));
        let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            match self.connections.client.get(&url).send().await {
                Ok(resp) if resp.status().is_success() => return Ok(()),
                Ok(resp) => {
                    debug!(status = %resp.status(), %url, "vers spare probe not ready");
                }
                Err(error) => {
                    debug!(%error, %url, "waiting for vers spare probe");
                }
            }
            if tokio::time::Instant::now() >= deadline {
                anyhow::bail!("vers-vmm spare readiness timed out at {url}");
            }
            tokio::time::sleep(READY_POLL_INTERVAL).await;
        }
    }

    fn spare_env(
        request: &CreateSpareRequest,
        control_plane: &str,
        token: &str,
        skip_prewarm: bool,
    ) -> BTreeMap<String, String> {
        let mut env = BTreeMap::from([
            ("DURABLE_ACTORS_PROCESS_ROLE".into(), "spare".into()),
            ("DURABLE_ACTORS_SPARE_TOKEN".into(), token.into()),
            (
                "DURABLE_ACTORS_CONTROL_PLANE_URL".into(),
                control_plane.into(),
            ),
            ("DURABLE_ACTORS_SPARE_READY_FILE".into(), READY_FILE.into()),
            ("TOKIO_WORKER_THREADS".into(), "2".into()),
            (
                "DURABLE_ACTORS_SDK_HOST".into(),
                "/node_modules/durable-actors/host.js".into(),
            ),
            (
                "DURABLE_ACTORS_EXECUTOR_RUNTIME".into(),
                if request.image_ref.contains("python") {
                    "python".into()
                } else {
                    "typescript".into()
                },
            ),
            ("RUST_LOG".into(), "warn,durable_actors=info".into()),
        ]);
        if skip_prewarm {
            env.insert("DURABLE_ACTORS_SPARE_SKIP_PREWARM".into(), "1".into());
        }
        if let Some(endpoint) = &request.otlp_endpoint {
            env.insert("OTEL_EXPORTER_OTLP_ENDPOINT".into(), endpoint.clone());
        }
        env
    }

    async fn post_sandbox(&self, body: &CreateSandboxBody<'_>) -> Result<VersSandbox> {
        let response = self
            .auth(self.api_client.post(self.endpoint("v1/sandboxes")))
            .json(body)
            .send()
            .await
            .context("create vers-vmm sandbox")?;
        let status = response.status();
        let parsed: CreateSandboxResponse = response
            .json()
            .await
            .context("decode vers-vmm sandbox creation response")?;
        ensure!(
            status.is_success() && parsed.ok,
            "vers-vmm sandbox creation failed ({status}): {}",
            parsed.error.unwrap_or_else(|| "unknown error".into())
        );
        parsed
            .sandbox
            .context("vers-vmm sandbox response missing sandbox payload")
    }

    async fn ensure_warm_snapshot(
        &self,
        request: &CreateSpareRequest,
        vers_region: &str,
        control_plane: &str,
    ) -> Result<CachedSnapshot> {
        let key = (request.image_ref.clone(), request.canonical_region.clone());
        self.warm_snapshots
            .try_get_with(key, async {
                let token = format!(
                    "{}{}",
                    uuid::Uuid::new_v4().simple(),
                    uuid::Uuid::new_v4().simple()
                );
                let env = Self::spare_env(request, control_plane, &token, true);
                let body = CreateSandboxBody {
                    name: "durable-actors-warm-seed",
                    template: self.resolve_template(&request.image_ref),
                    snapshot: None,
                    command: vec!["/usr/local/bin/durable-actors"],
                    env,
                    cwd: Some("/"),
                    ports: vec![7101, 7102],
                    timeout_secs: 120,
                    tags: BTreeMap::from([
                        ("managed-by".into(), "durable-actors-seed".into()),
                        ("region".into(), vers_region.into()),
                    ]),
                };
                let seed = self.post_sandbox(&body).await?;
                let seed_id = seed.id.clone();
                let mut cleanup = SandboxCleanup {
                    client: self.api_client.clone(),
                    url: self.endpoint(&format!("v1/sandboxes/{seed_id}")),
                    api_key: self.config.api_key.clone(),
                    resource_id: Some(seed_id.clone()),
                };
                let control_route = seed
                    .ports
                    .get("7102")
                    .cloned()
                    .context("vers-vmm seed sandbox missing port 7102 route")?;

                // Wait until Bun host.js has booted and connected over IPC (zero sleep guesswork).
                self.wait_for_probe(&control_route, "readyz").await?;

                // Freeze warm Rust + Bun RAM into an immutable snapshot and stop the seed (0 VMs alive).
                let snap_resp = self
                    .auth(
                        self.api_client
                            .post(self.endpoint(&format!("v1/sandboxes/{seed_id}/snapshot"))),
                    )
                    .json(&SnapshotSandboxBody {
                        name: &format!("durable-actors-{}", request.canonical_region),
                        stop: true,
                    })
                    .send()
                    .await
                    .context("snapshot warm vers-vmm spare")?;
                let status = snap_resp.status();
                let parsed: SnapshotSandboxResponse = snap_resp
                    .json()
                    .await
                    .context("decode vers-vmm snapshot response")?;
                ensure!(
                    status.is_success() && parsed.ok,
                    "vers-vmm snapshot failed ({status}): {}",
                    parsed.error.unwrap_or_else(|| "unknown error".into())
                );
                let snap = parsed
                    .snapshot
                    .context("vers-vmm snapshot response missing snapshot payload")?;
                cleanup.resource_id = None;
                info!(
                    snapshot_id = %snap.id,
                    ram_kib = snap.ram_kib,
                    disk_kib = snap.disk_kib,
                    sleep_us = snap.sleep_us,
                    region = %request.canonical_region,
                    "sealed warm durable-actors spare snapshot on vers-vmm"
                );
                anyhow::Ok(CachedSnapshot {
                    snapshot_id: snap.id,
                    token,
                })
            })
            .await
            .map_err(|error| anyhow::anyhow!("warm vers-vmm snapshot failed: {error:#}"))
    }

    async fn create_spare_from_snapshot(
        &self,
        request: &CreateSpareRequest,
        vers_region: &str,
        snap: &CachedSnapshot,
    ) -> Result<SpareHandle> {
        let body = CreateSandboxBody {
            name: &request.name,
            template: None,
            snapshot: Some(&snap.snapshot_id),
            command: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            ports: vec![7101, 7102],
            timeout_secs: self.config.timeout.as_secs(),
            tags: BTreeMap::from([
                ("managed-by".into(), "durable-actors".into()),
                ("region".into(), vers_region.into()),
            ]),
        };
        let sandbox = self.post_sandbox(&body).await?;
        let resource_id = sandbox.id.clone();
        let route = sandbox
            .ports
            .get("7101")
            .cloned()
            .context("vers-vmm snapshot sandbox missing port 7101 route")?;
        let control_route = sandbox
            .ports
            .get("7102")
            .cloned()
            .context("vers-vmm snapshot sandbox missing port 7102 route")?;
        debug!(
            sandbox_id = %resource_id,
            snapshot_id = %snap.snapshot_id,
            vers_wake_us = sandbox.clone_us,
            %route,
            %control_route,
            "vers-vmm micro-VM woken from warm durable-actors snapshot"
        );
        Ok(SpareHandle {
            node: String::new(),
            name: request.name.clone(),
            resource_id,
            route,
            control_route,
            control_token: snap.token.clone(),
            canonical_region: request.canonical_region.clone(),
        })
    }
}

#[async_trait]
impl SandboxCluster for VersCluster {
    async fn create_spare(&self, request: &CreateSpareRequest) -> Result<SpareHandle> {
        let vers_region = self
            .config
            .regions
            .get(&request.canonical_region)
            .context("no vers-vmm placement for actor region")?;
        let control_plane = request
            .control_plane_url
            .as_ref()
            .context("spare control-plane URL required")?;

        if self.config.snapshot_spares {
            let snap = self
                .ensure_warm_snapshot(request, vers_region, control_plane)
                .await?;
            match self
                .create_spare_from_snapshot(request, vers_region, &snap)
                .await
            {
                Ok(handle) => return Ok(handle),
                Err(error) if format!("{error:#}").contains("not found") => {
                    // vers-vmm restarted and dropped in-memory snapshots; rebuild once cleanly.
                    let key = (request.image_ref.clone(), request.canonical_region.clone());
                    self.warm_snapshots.invalidate(&key).await;
                    let fresh = self
                        .ensure_warm_snapshot(request, vers_region, control_plane)
                        .await?;
                    return self
                        .create_spare_from_snapshot(request, vers_region, &fresh)
                        .await;
                }
                Err(error) => return Err(error),
            }
        }

        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let env = Self::spare_env(request, control_plane, &token, true);
        let body = CreateSandboxBody {
            name: &request.name,
            template: self.resolve_template(&request.image_ref),
            snapshot: None,
            command: vec!["/usr/local/bin/durable-actors"],
            env,
            cwd: Some("/"),
            ports: vec![7101, 7102],
            timeout_secs: self.config.timeout.as_secs(),
            tags: BTreeMap::from([
                ("managed-by".into(), "durable-actors".into()),
                ("region".into(), vers_region.clone()),
            ]),
        };

        let sandbox = self.post_sandbox(&body).await?;
        let resource_id = sandbox.id.clone();

        let mut cleanup = SandboxCleanup {
            client: self.api_client.clone(),
            url: self.endpoint(&format!("v1/sandboxes/{resource_id}")),
            api_key: self.config.api_key.clone(),
            resource_id: Some(resource_id.clone()),
        };

        let route = sandbox
            .ports
            .get("7101")
            .cloned()
            .context("vers-vmm sandbox missing port 7101 route")?;
        let control_route = sandbox
            .ports
            .get("7102")
            .cloned()
            .context("vers-vmm sandbox missing port 7102 route")?;

        debug!(
            sandbox_id = %resource_id,
            vers_clone_us = sandbox.clone_us,
            %route,
            %control_route,
            "vers-vmm micro-VM cloned for durable-actors spare"
        );

        self.wait_for_probe(&control_route, "healthz").await?;
        cleanup.resource_id = None;

        Ok(SpareHandle {
            node: String::new(),
            name: request.name.clone(),
            resource_id,
            route,
            control_route,
            control_token: token,
            canonical_region: request.canonical_region.clone(),
        })
    }

    async fn retire_spare(&self, spare: &SpareHandle) -> Result<()> {
        if spare.resource_id.is_empty() {
            return Ok(());
        }
        self.delete_sandbox(&spare.resource_id).await
    }

    async fn stopped_spares(&self, spares: &[SpareHandle]) -> Result<Vec<String>> {
        let response = self
            .auth(
                self.api_client
                    .get(self.endpoint("v1/sandboxes"))
                    .query(&[("tag", "managed-by:durable-actors"), ("state", "running")]),
            )
            .send()
            .await
            .context("list vers-vmm sandboxes")?
            .error_for_status()
            .context("vers-vmm sandbox list failed")?;
        let parsed: ListSandboxesResponse = response
            .json()
            .await
            .context("decode vers-vmm sandbox list")?;
        ensure!(parsed.ok, "vers-vmm sandbox list returned ok=false");
        let running: HashSet<_> = parsed
            .sandboxes
            .into_iter()
            .filter(|s| s.state.is_empty() || s.state == "running")
            .map(|s| s.id)
            .collect();
        Ok(spares
            .iter()
            .filter(|spare| !running.contains(&spare.resource_id))
            .map(|spare| spare.resource_id.clone())
            .collect())
    }
}

struct SandboxCleanup {
    client: reqwest::Client,
    url: String,
    api_key: Option<String>,
    resource_id: Option<String>,
}

impl Drop for SandboxCleanup {
    fn drop(&mut self) {
        if let Some(resource_id) = self.resource_id.take() {
            let client = self.client.clone();
            let url = self.url.clone();
            let api_key = self.api_key.clone();
            tokio::spawn(async move {
                let mut req = client.delete(&url);
                if let Some(key) = api_key.filter(|k| !k.is_empty()) {
                    req = req.bearer_auth(key);
                }
                if let Err(error) = req.send().await {
                    warn!(%resource_id, %error, "failed to retire vers-vmm sandbox after startup failure");
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn template_resolution_prefers_exact_then_runtime_then_default() {
        let cluster = VersCluster {
            api_client: reqwest::Client::new(),
            connections: HostConnections::new().unwrap(),
            warm_snapshots: Cache::builder().build(),
            config: VersConfig {
                api_url: "http://127.0.0.1:8787".into(),
                api_key: None,
                regions: BTreeMap::from([("north-america-central".into(), "default".into())]),
                templates: BTreeMap::from([
                    ("typescript".into(), "durable-actors-ts".into()),
                    ("python".into(), "durable-actors-py".into()),
                ]),
                timeout: Duration::from_secs(3600),
                snapshot_spares: true,
            },
        };
        assert_eq!(
            cluster.resolve_template("ghcr.io/terse/typescript@sha256:0000"),
            Some("durable-actors-ts")
        );
        assert_eq!(
            cluster.resolve_template("ghcr.io/terse/python@sha256:0000"),
            Some("durable-actors-py")
        );
    }
}
