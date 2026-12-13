use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{FutureExt, StreamExt, future::BoxFuture};
use moka::ops::compute::Op;

use super::{
    ActorHostHandle, CreateSpareRequest, SpareHandle,
    assignment::{self, AssignmentOutcomeUnknown},
    remote::{RemoteSandboxProvider, SandboxCluster},
    secrets::SecretResolver,
};

mod api;
pub(crate) mod caller_identity;
pub(crate) mod capacity;
#[cfg(target_os = "linux")]
pub mod guest;
mod placeholders;
pub mod sandboxd;
mod sandboxd_pods;
mod size;
mod sizes;

use api::{CreateVm, Inventory};
use caller_identity::Credentials;
use size::VmSize;

#[derive(Clone)]
pub(crate) struct FirecrackerConfig {
    pub namespace: String,
    pub sandboxd_selector: String,
    pub sandboxd_port: u16,
    pub sandboxd_token_file: std::path::PathBuf,
    pub capacity: Option<capacity::CapacityConfig>,
}

pub(crate) async fn provider(
    config: FirecrackerConfig,
    credentials: Arc<dyn Credentials>,
    secrets: Arc<dyn SecretResolver>,
    connections: super::connections::HostConnections,
    autoscale: Option<tokio_util::sync::CancellationToken>,
) -> Result<RemoteSandboxProvider> {
    let capacity = config.capacity.clone();
    let fleet = Arc::new(Fleet::new(config, credentials).await?);
    if let (Some(capacity), Some(stop)) = (capacity, autoscale) {
        tokio::spawn(capacity::run(fleet.clone(), capacity, stop));
    }
    RemoteSandboxProvider::new("firecracker", Arc::new(fleet), secrets, connections)
}

pub(crate) struct Fleet {
    http: reqwest::Client,
    /// Without a total timeout: an assignment's call may run as long as any call, while keep-alive
    /// pings notice a sandboxd that is gone.
    assigning: reqwest::Client,
    credentials: Arc<dyn Credentials>,
    pods: sandboxd_pods::SandboxdPods,
    config: FirecrackerConfig,
    view: Mutex<FleetView>,
    surveying: tokio::sync::Mutex<()>,
    inventories: moka::future::Cache<String, Observed>,
}

/// A sandboxd's running VMs as its inventory taken at `at` listed them; `None` if it didn't answer.
#[derive(Clone)]
struct Observed {
    at: Instant,
    vms: Option<Arc<HashSet<String>>>,
}

#[derive(Default)]
struct FleetView {
    surveyed: Option<Instant>,
    daemons: HashMap<String, Inventory>,
}

const SURVEY_INTERVAL: Duration = Duration::from_secs(1);
const INVENTORY_REUSE: Duration = Duration::from_secs(1);

/// The assignment a create carries, once the control plane has it; `None` if it never will.
type PendingAssignment = futures_util::future::Shared<BoxFuture<'static, Option<Bytes>>>;
pub(crate) type Assigned = (SpareHandle, ActorHostHandle);

impl Fleet {
    pub async fn new(config: FirecrackerConfig, credentials: Arc<dyn Credentials>) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(1))
                .timeout(Duration::from_secs(120))
                .build()?,
            assigning: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(1))
                .http2_prior_knowledge()
                .http2_keep_alive_interval(Duration::from_secs(20))
                .http2_keep_alive_timeout(Duration::from_secs(5))
                .http2_keep_alive_while_idle(true)
                .build()?,
            credentials,
            pods: sandboxd_pods::SandboxdPods::connect(
                &config.namespace,
                config.sandboxd_selector.clone(),
            )
            .await?,
            config,
            view: Mutex::default(),
            surveying: tokio::sync::Mutex::new(()),
            inventories: moka::future::Cache::builder()
                .time_to_live(INVENTORY_REUSE)
                .build(),
        })
    }

    async fn candidates(self: &Arc<Self>, node: Option<&str>, size: Size) -> Result<Vec<String>> {
        let surveyed = self.view.lock().unwrap().surveyed;
        let stale = surveyed.is_none_or(|surveyed| surveyed.elapsed() > SURVEY_INTERVAL);
        let fits = self.fits(node, size);
        if !stale {
            return Ok(fits);
        }
        if fits.is_empty() {
            self.refresh(surveyed).await?;
            return Ok(self.fits(node, size));
        }
        let fleet = self.clone();
        tokio::spawn(async move {
            if let Err(error) = fleet.refresh(surveyed).await {
                tracing::warn!(error = %format!("{error:#}"), "Firecracker fleet not surveyed");
            }
        });
        Ok(fits)
    }

    fn fits(&self, node: Option<&str>, size: Size) -> Vec<String> {
        order(&self.view.lock().unwrap().daemons, node, size)
    }

    async fn refresh(&self, seen: Option<Instant>) -> Result<()> {
        let _surveying = self.surveying.lock().await;
        if self.view.lock().unwrap().surveyed != seen {
            return Ok(());
        }
        let daemons = self.survey().await?;
        *self.view.lock().unwrap() = FleetView {
            surveyed: Some(Instant::now()),
            daemons,
        };
        Ok(())
    }

    async fn survey(&self) -> Result<HashMap<String, Inventory>> {
        let daemons = self.daemons().await?;
        let surveyed = futures_util::future::join_all(
            daemons
                .iter()
                .map(|sandboxd| async move { (sandboxd.clone(), self.inventory(sandboxd).await) }),
        )
        .await;
        Ok(surveyed
            .into_iter()
            .filter_map(|(sandboxd, inventory)| match inventory {
                Ok(inventory) => Some((sandboxd, inventory)),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd unavailable");
                    None
                }
            })
            .collect())
    }

    fn placed(&self, sandboxd: &str, size: Size) {
        if let Some(inventory) = self.view.lock().unwrap().daemons.get_mut(sandboxd) {
            inventory.used_mib += size.memory_mib;
            inventory.reserved_cpu_millis += size.cpu_millis;
        }
    }

    fn full(&self, sandboxd: &str) {
        if let Some(inventory) = self.view.lock().unwrap().daemons.get_mut(sandboxd) {
            inventory.used_mib = inventory.memory_mib;
        }
    }

    async fn daemons(&self) -> Result<HashSet<String>> {
        Ok(self
            .pods
            .addresses()
            .await?
            .into_iter()
            .map(|address| format!("{address}:{}", self.config.sandboxd_port))
            .collect())
    }

    async fn inventory(&self, sandboxd: &str) -> Result<Inventory> {
        Ok(self
            .http
            .get(format!("http://{sandboxd}/inventory"))
            .bearer_auth(self.credentials.current()?)
            .timeout(Duration::from_secs(5))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    async fn create_on(
        &self,
        sandboxd: &str,
        request: &CreateVm,
    ) -> Result<SpareHandle, Placement> {
        let token = self.credentials.current().map_err(Placement::Failed)?;
        let response = self
            .http
            .post(format!("http://{sandboxd}/vms"))
            .bearer_auth(token)
            .json(request)
            .send()
            .await
            .map_err(|error| Placement::Unavailable(error.into()))?;
        let status = response.status();
        if !status.is_success() {
            let reason = response.text().await.unwrap_or_default();
            return Err(declined(sandboxd, status, reason));
        }
        response
            .json()
            .await
            .map_err(|error| Placement::Failed(error.into()))
    }
}

impl Fleet {
    async fn create_assigned_on(
        self: &Arc<Self>,
        sandboxd: &str,
        request: &CreateVm,
        assignment: &PendingAssignment,
    ) -> Result<Assigned, Placement> {
        let token = self.credentials.current().map_err(Placement::Failed)?;
        let sent = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let body = assigned_body(request, assignment.clone(), sent.clone())?;
        let response = self
            .assigning
            .post(format!("http://{sandboxd}/vms"))
            .bearer_auth(token)
            .body(body)
            .send()
            .await;
        let response = match response {
            Ok(response) => response,
            Err(_) if assignment.peek() == Some(&None) => {
                return Err(Placement::Failed(anyhow::anyhow!("assignment abandoned")));
            }
            Err(error) if !sent.load(std::sync::atomic::Ordering::Acquire) => {
                return Err(Placement::Unavailable(error.into()));
            }
            Err(error) => {
                // The VM may have started and its host taken the assignment; neither is wanted now.
                self.retire_attempt(sandboxd.to_owned(), request.name.clone());
                return Err(Placement::Failed(
                    anyhow::Error::new(error).context(AssignmentOutcomeUnknown),
                ));
            }
        };
        assigned_reply(sandboxd, response).await
    }
}

/// The VM's line, sent at once so its restore starts, then the assignment's once it comes.
fn assigned_body(
    request: &CreateVm,
    assignment: PendingAssignment,
    sent: Arc<std::sync::atomic::AtomicBool>,
) -> Result<reqwest::Body, Placement> {
    let mut line = serde_json::to_vec(request).map_err(|error| Placement::Failed(error.into()))?;
    line.push(b'\n');
    let assignment = async move {
        let assignment = assignment.await.ok_or_else(|| {
            std::io::Error::other("the assignment was abandoned before it was sent")
        })?;
        sent.store(true, std::sync::atomic::Ordering::Release);
        Ok::<_, std::io::Error>(assignment)
    };
    let lines = futures_util::stream::once(async move { Ok(Bytes::from(line)) })
        .chain(futures_util::stream::once(assignment));
    Ok(reqwest::Body::wrap_stream(lines))
}

async fn assigned_reply(
    sandboxd: &str,
    response: reqwest::Response,
) -> Result<Assigned, Placement> {
    #[derive(serde::Deserialize)]
    struct Reply {
        spare: SpareHandle,
        host: ActorHostHandle,
    }
    let status = response.status();
    if status.is_success() {
        return response
            .json::<Reply>()
            .await
            .map(|reply| (reply.spare, reply.host))
            .map_err(|error| {
                Placement::Failed(anyhow::Error::new(error).context(AssignmentOutcomeUnknown))
            });
    }
    let outcome = response
        .headers()
        .get(sandboxd::OUTCOME)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    match outcome.as_deref() {
        Some("host") if assignment::declined_before_execution(status) => {
            Err(Placement::Failed(assignment::declined(response).await))
        }
        Some(_) => Err(Placement::Failed(
            anyhow::anyhow!("host did not take its assignment: {status}")
                .context(AssignmentOutcomeUnknown),
        )),
        None => Err(declined(
            sandboxd,
            status,
            response.text().await.unwrap_or_default(),
        )),
    }
}

fn declined(sandboxd: &str, status: reqwest::StatusCode, reason: String) -> Placement {
    match status {
        reqwest::StatusCode::SERVICE_UNAVAILABLE => {
            Placement::Full(anyhow::Error::new(super::NoCapacity).context(reason))
        }
        reqwest::StatusCode::INTERNAL_SERVER_ERROR => {
            Placement::Unavailable(anyhow::anyhow!(reason))
        }
        _ => Placement::Failed(anyhow::anyhow!("sandboxd {sandboxd}: {status} {reason}")),
    }
}

enum Placement {
    Full(anyhow::Error),
    Unavailable(anyhow::Error),
    Failed(anyhow::Error),
}

#[async_trait]
impl SandboxCluster for Arc<Fleet> {
    fn prepare_sizes(&self, resources: Vec<super::ResourceLimits>) {
        let fleet = self.clone();
        tokio::spawn(async move { fleet.prepare_sizes_everywhere(resources).await });
    }

    async fn create_spare(&self, request: &CreateSpareRequest) -> Result<SpareHandle> {
        let vm = vm_for(request)?;
        let size = Size::of(&vm);
        let mut last =
            anyhow::Error::new(super::NoCapacity).context("no sandboxd has room for the VM");
        for sandboxd in self.candidates(vm_node(request), size).await? {
            self.placed(&sandboxd, size);
            match self.create_on(&sandboxd, &vm).await {
                Ok(spare) => {
                    return Ok(SpareHandle {
                        canonical_region: request.canonical_region.clone(),
                        ..spare
                    });
                }
                Err(Placement::Full(error)) => {
                    self.full(&sandboxd);
                    last = error;
                }
                Err(Placement::Unavailable(error)) => {
                    tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd did not start the VM");
                    self.full(&sandboxd);
                    self.retire_attempt(sandboxd, vm.name.clone());
                    last = error;
                }
                Err(Placement::Failed(error)) => return Err(error),
            }
        }
        Err(last)
    }

    async fn create_assigned(
        &self,
        request: &CreateSpareRequest,
        assignment: tokio::sync::oneshot::Receiver<Vec<u8>>,
    ) -> Result<Assigned> {
        let assignment: PendingAssignment = assignment
            .map(|sent| sent.ok().map(Bytes::from))
            .boxed()
            .shared();
        let vm = vm_for(request)?;
        let size = Size::of(&vm);
        let mut last =
            anyhow::Error::new(super::NoCapacity).context("no sandboxd has room for the VM");
        for sandboxd in self.candidates(vm_node(request), size).await? {
            self.placed(&sandboxd, size);
            match self.create_assigned_on(&sandboxd, &vm, &assignment).await {
                Ok((spare, host)) => {
                    let spare = SpareHandle {
                        canonical_region: request.canonical_region.clone(),
                        ..spare
                    };
                    return Ok((spare, host));
                }
                Err(Placement::Full(error)) => {
                    self.full(&sandboxd);
                    last = error;
                }
                Err(Placement::Unavailable(error)) => {
                    tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd did not start the VM");
                    self.full(&sandboxd);
                    self.retire_attempt(sandboxd, vm.name.clone());
                    last = error;
                }
                Err(Placement::Failed(error)) => return Err(error),
            }
        }
        Err(last)
    }

    fn starts_for_actors(&self) -> bool {
        true
    }

    fn retirement_proves_stop(&self) -> bool {
        true
    }

    async fn retire_spare(&self, spare: &SpareHandle) -> Result<()> {
        if spare.resource_id.is_empty() {
            // Its creation never answered, so the VM may be on any sandboxd, listed or not.
            for sandboxd in self.daemons().await? {
                self.delete_vm(&sandboxd, &spare.name).await?;
            }
            return Ok(());
        }
        let sandboxd = sandboxd_of(&spare.resource_id)?;
        let Err(error) = self.delete_vm(sandboxd, &spare.name).await else {
            return Ok(());
        };
        if spare.node.is_empty()
            || !vms_stopped(
                sandboxd,
                self.config.sandboxd_port,
                &self.pods.on_node(&spare.node).await?,
            )
        {
            return Err(error.context("the VM may still run on an unreachable sandboxd"));
        }
        tracing::info!(
            event = "firecracker_spare_node_gone",
            sandboxd,
            vm = %spare.name,
            error = %format!("{error:#}"),
            "retired a spare whose sandboxd is gone"
        );
        Ok(())
    }

    async fn stopped_spares(&self, spares: &[SpareHandle]) -> Result<Vec<String>> {
        let since = Instant::now();
        let listed = self.daemons().await?;
        let daemons: HashSet<&str> = spares
            .iter()
            .map(|spare| sandboxd_of(&spare.resource_id))
            .collect::<Result<_>>()?;
        let running = futures_util::future::join_all(
            daemons
                .into_iter()
                .filter(|sandboxd| listed.contains(*sandboxd))
                .map(|sandboxd| async move { (sandboxd, self.running_vms(sandboxd, since).await) }),
        )
        .await
        .into_iter()
        .filter_map(|(sandboxd, vms)| Some((sandboxd, vms?)))
        .collect();
        stopped(spares, &running)
    }
}

impl Fleet {
    /// Callers asking about one sandboxd at once share a single inventory request. One taken
    /// before `since` is never reused: it can't list a VM whose record was read after it.
    async fn running_vms(&self, sandboxd: &str, since: Instant) -> Option<Arc<HashSet<String>>> {
        self.inventories
            .entry_by_ref(sandboxd)
            .and_compute_with(|cached| async move {
                match cached {
                    Some(cached) if cached.value().at >= since => Op::Nop,
                    _ => Op::Put(self.observe(sandboxd).await),
                }
            })
            .await
            .into_entry()
            .and_then(|entry| entry.into_value().vms)
    }

    async fn observe(&self, sandboxd: &str) -> Observed {
        let at = Instant::now();
        let vms = match self.inventory(sandboxd).await {
            Ok(inventory) => Some(Arc::new(inventory.vms.into_iter().collect())),
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd unavailable");
                None
            }
        };
        Observed { at, vms }
    }
}

fn vm_for(request: &CreateSpareRequest) -> Result<CreateVm> {
    let placement = request
        .placement
        .as_ref()
        .context("Firecracker VMs start for one actor; set the spare pool's idle count to 0")?;
    Ok(CreateVm {
        name: request.name.clone(),
        actor: placement.actor.clone(),
        resources: request.resources.clone(),
        reserve_cpu: placement.reserve_cpu,
        code: placement.code.clone(),
    })
}

fn vm_node(request: &CreateSpareRequest) -> Option<&str> {
    request.placement.as_ref()?.node.as_deref()
}

/// A VM is gone once its node has no sandboxd left, or once a newer sandboxd runs there: each
/// sandboxd kills the VMs of the one before it when it starts.
fn vms_stopped(sandboxd: &str, port: u16, on_node: &[Option<String>]) -> bool {
    on_node.is_empty()
        || on_node
            .iter()
            .flatten()
            .any(|address| format!("{address}:{port}") != sandboxd)
}

/// VMs outlive a sandboxd that is gone or doesn't answer, so only its own inventory says a VM
/// stopped.
fn stopped(
    spares: &[SpareHandle],
    running: &HashMap<&str, Arc<HashSet<String>>>,
) -> Result<Vec<String>> {
    let mut stopped = Vec::new();
    for spare in spares {
        if running
            .get(sandboxd_of(&spare.resource_id)?)
            .is_some_and(|vms| !vms.contains(&spare.name))
        {
            stopped.push(spare.resource_id.clone());
        }
    }
    Ok(stopped)
}

impl Fleet {
    /// A create whose reply was lost may still have started the VM, which no handle would track.
    fn retire_attempt(self: &Arc<Self>, sandboxd: String, name: String) {
        let fleet = self.clone();
        tokio::spawn(async move {
            if let Err(error) = fleet.delete_vm(&sandboxd, &name).await {
                tracing::warn!(error = %format!("{error:#}"), sandboxd, "Firecracker VM of a failed start left to its sandboxd");
            }
        });
    }

    async fn delete_vm(&self, sandboxd: &str, name: &str) -> Result<()> {
        let response = self
            .http
            .delete(format!("http://{sandboxd}/vms/{name}"))
            .bearer_auth(self.credentials.current()?)
            .send()
            .await?;
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
    }
}

impl Fleet {
    pub async fn drain(&self, sandboxd: &str) -> Result<()> {
        self.http
            .post(format!("http://{sandboxd}/drain"))
            .bearer_auth(self.credentials.current()?)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
struct Size {
    memory_mib: u64,
    cpu_millis: u64,
}

impl Size {
    fn of(vm: &CreateVm) -> Self {
        Self {
            memory_mib: u64::from(VmSize::of(&vm.resources).memory_mib),
            cpu_millis: vm.reserved_cpu_millis(),
        }
    }
}

fn order(daemons: &HashMap<String, Inventory>, node: Option<&str>, size: Size) -> Vec<String> {
    let mut fits: Vec<(&String, &Inventory)> = daemons
        .iter()
        .filter(|(_, inventory)| inventory.fits(size.memory_mib, size.cpu_millis))
        .collect();
    fits.sort_by_key(|(sandboxd, inventory)| {
        (
            std::cmp::Reverse(node.is_some_and(|node| inventory.node == node)),
            std::cmp::Reverse(inventory.free_mib()),
            (*sandboxd).clone(),
        )
    });
    fits.into_iter()
        .map(|(sandboxd, _)| sandboxd.clone())
        .collect()
}

fn sandboxd_of(resource_id: &str) -> Result<&str> {
    resource_id
        .split_once('/')
        .map(|(sandboxd, _)| sandboxd)
        .context("Firecracker resource ID names no sandboxd")
}

#[cfg(test)]
#[path = "../../tests/unit/sandbox/firecracker/fleet.rs"]
mod tests;
