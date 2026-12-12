use std::{
    collections::{HashMap, VecDeque},
    fs::File,
    future::Future,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use futures_util::future::join_all;
use serde_json::json;
use tokio::{
    process::Child,
    sync::{Notify, Semaphore},
    task::JoinHandle,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use super::{
    bases::ParkedBases,
    code_disk::CodeDisks,
    config::SandboxdConfig,
    disks::{BlankDisks, SCRATCH, SCRATCH_IMAGE, SLOT, SLOT_IMAGE},
    jail::{Jail, Limits},
    logs::{ExitNote, LogSource, relay_console, relay_host_logs},
    node_restores::{NodeRestores, RestoreSource},
    parked::ParkedDatabases,
    size_snapshots::{self, SizeSnapshots},
    snapshot_store::SnapshotStore,
    telemetry::{self, Sample, Telemetry},
};
use crate::{
    actor::ActorKey,
    bundle::ActorBundle,
    platform_events::sandboxes::KillReason,
    sandbox::{
        ResourceLimits, SpareHandle,
        firecracker::{
            api::{CreateVm, Inventory},
            size::{VmSize, executor_memory_max_bytes},
        },
    },
};

const VMM_OVERHEAD_MIB: u32 = 64;
const STARTUP_MEMORY_MIB: [u32; 2] = [512, 1024];
const EXIT_NOTE_GRACE: Duration = Duration::from_millis(250);
/// A guest too busy to answer in time misses one usage sample.
const USAGE_TIMEOUT: Duration = Duration::from_secs(2);
/// A cell that used less CPU than this since its last sample keeps its memory figure, without
/// waking its guest; asking costs the cell some CPU itself.
const IDLE_CELL_USEC: u64 = 2_000;
/// 28 s for the host to seal its actor and release its lease, then 10 s to park its database.
const STOP_GRACE: Duration = Duration::from_secs(45);
const KILL_WAIT: Duration = Duration::from_secs(5);
const RESTORED_SLOT: &str = "slot-restored.img";

pub(super) struct Vms {
    config: Arc<SandboxdConfig>,
    memory: Arc<Budget>,
    cpu: Arc<Budget>,
    size_snapshots: Arc<SizeSnapshots>,
    code: Arc<CodeDisks>,
    parked: ParkedDatabases,
    disks: Arc<BlankDisks>,
    scratch: Arc<BlankDisks>,
    bases: ParkedBases,
    base_uploads: tokio_util::task::TaskTracker,
    restores: Semaphore,
    node_restores: Arc<NodeRestores>,
    telemetry: Telemetry,
    state: Mutex<State>,
    standby_wanted: Notify,
    actors: Mutex<HashMap<ActorKey, Arc<tokio::sync::Mutex<()>>>>,
}

#[derive(Default)]
struct State {
    standby: VecDeque<StandbyVmm>,
    /// Used oldest first: a VM restored right after its actor's previous VM stopped gets other
    /// ports, so the control plane never reuses a connection pooled to the stopped one.
    free_cells: VecDeque<u32>,
    next_id: u64,
    vms: HashMap<String, Vm>,
    draining: bool,
    stopping: bool,
}

struct StandbyVmm {
    cell: u32,
    jail: Jail,
    vmm: Child,
}

struct Vm {
    id: u64,
    cell: u32,
    _memory: Lease,
    _cpu: Lease,
    actor: ActorKey,
    jail: Jail,
    vmm: Option<Vmm>,
    exit: ExitNote,
    tasks: Vec<AbortOnDropHandle<()>>,
    retiring: bool,
    cell_usec: Option<(u64, Instant)>,
    memory: Option<(u64, Option<u64>)>,
    oom_kills: u64,
    furnished: bool,
    /// Its guest mounts the slot once the node has restored its actor, or found nothing to restore.
    slot_deferred: bool,
}

/// The VMM process belongs to the task that waits for it to exit.
struct Vmm {
    signals: Signals,
    exited: JoinHandle<()>,
}

#[derive(Clone, Default)]
struct Signals {
    kill: CancellationToken,
    stopping: CancellationToken,
    reaped: CancellationToken,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Exit {
    Unmounted,
    Failed,
    Retired,
    Killed(KillReason),
}

impl Vms {
    pub fn new(
        config: Arc<SandboxdConfig>,
        telemetry: Telemetry,
        bases: ParkedBases,
        snapshots: Option<SnapshotStore>,
    ) -> Arc<Self> {
        let blank = |image: &str| {
            let image = config.local_images().join(image);
            BlankDisks::new(image, config.blank_disks(), config.standby_vmms)
        };
        let (disks, scratch) = (blank(SLOT_IMAGE), blank(SCRATCH_IMAGE));
        let memory = Budget::new(config.memory_mib);
        Arc::new(Self {
            size_snapshots: Arc::new(SizeSnapshots::new(
                memory.clone(),
                snapshots,
                startup_sizes(&config).into_iter().collect(),
            )),
            code: CodeDisks::new(&config),
            memory,
            cpu: Budget::new(config.cpu_millis),
            parked: ParkedDatabases::new(
                config.parked(),
                config.parked_retention,
                config.parked_disk_share,
            ),
            disks,
            scratch,
            bases,
            base_uploads: tokio_util::task::TaskTracker::new(),
            restores: Semaphore::new(config.restore_concurrency.max(1)),
            node_restores: Arc::new(NodeRestores::new(
                config.directory.join("node-restores"),
                config.guest.control_plane_url.clone(),
            )),
            telemetry,
            state: Mutex::new(State {
                free_cells: (1..=config.cells).collect(),
                ..State::default()
            }),
            standby_wanted: Notify::new(),
            actors: Mutex::default(),
            config,
        })
    }

    pub async fn prepare(self: &Arc<Self>) -> Result<()> {
        tokio::fs::create_dir_all(self.config.parked()).await?;
        self.node_restores.prepare().await?;
        self.code.prepare(&self.config).await?;
        tokio::spawn(super::jail::create_cell_cgroups(
            (1..=self.config.cells).collect(),
        ));
        tokio::spawn(self.disks.clone().refill());
        tokio::spawn(self.scratch.clone().refill());
        tokio::spawn(self.clone().pull_sizes());
        Ok(())
    }

    async fn pull_sizes(self: Arc<Self>) {
        let sizes = startup_sizes(&self.config);
        futures_util::future::join_all(sizes.into_iter().map(|size| self.prepare_size(size))).await;
    }

    pub fn prepare_sizes(self: &Arc<Self>, resources: Vec<ResourceLimits>) {
        let vms = self.clone();
        tokio::spawn(async move {
            for resources in &resources {
                vms.prepare_size(vms.size(resources)).await;
            }
        });
    }

    pub fn inventory(&self) -> Inventory {
        let state = self.state.lock().unwrap();
        Inventory {
            node: self.config.node.clone(),
            memory_mib: self.config.memory_mib,
            used_mib: self.memory.used(),
            cpu_millis: self.config.cpu_millis,
            reserved_cpu_millis: self.cpu.used(),
            vms: state.vms.keys().cloned().collect(),
            draining: state.draining,
            stopping: state.stopping,
            disk_short: self.disk_short(),
        }
    }

    fn disk_short(&self) -> bool {
        nix::sys::statvfs::statvfs(&self.config.directory).is_ok_and(|disk| {
            (disk.blocks_available() as f64)
                < disk.blocks() as f64 * self.config.min_free_disk_share
        })
    }

    /// `received` is when its request arrived, before the caller was authorized. An `assigned`
    /// VM's assignment follows its create, so the node may restore its actor.
    pub async fn create(
        self: &Arc<Self>,
        request: CreateVm,
        received: Instant,
        assigned: bool,
    ) -> Result<SpareHandle, CreateError> {
        let received_ms = received.elapsed().as_secs_f64() * 1000.0;
        let size = self.size(&request.resources);
        // A new size's snapshot is built before the VM's memory is held, so the two never add up.
        self.size_snapshots
            .get(&self.config, size)
            .await
            .map_err(|error| match error.is::<size_snapshots::MemoryFull>() {
                true => CreateError::Unavailable("the node's VM memory is full"),
                false => CreateError::Failed(error),
            })?;
        let reserved = self.reserve(&request, size)?;
        let (id, started) = (reserved.id, Instant::now());
        match self.start(&request, size, reserved, assigned).await {
            Ok(vm) => {
                tracing::info!(event = "firecracker_vm_started", vm = %request.name, size = %size.key(),
                    received_ms, duration_ms = started.elapsed().as_secs_f64() * 1000.0);
                Ok(vm)
            }
            Err(error) => {
                self.abandon(id).await;
                Err(CreateError::Failed(error))
            }
        }
    }

    pub async fn retire(&self, name: &str) -> Retired {
        let (signals, ask) = match self.retiring(name) {
            Retiring::Unknown => return Retired::Unknown,
            Retiring::Starting => return Retired::Stopped,
            Retiring::Running(signals, ask) => (signals, ask),
        };
        if let Some(jail) = ask
            && !stop_host(name, &jail).await
        {
            signals.kill.cancel();
        }
        match tokio::time::timeout(STOP_GRACE + KILL_WAIT, signals.reaped.cancelled()).await {
            Ok(()) => Retired::Stopped,
            Err(_) => Retired::Running,
        }
    }

    pub fn start_drain(self: &Arc<Self>) {
        if std::mem::replace(&mut self.state.lock().unwrap().draining, true) {
            return;
        }
        let vms = self.clone();
        tokio::spawn(async move { vms.drain().await });
    }

    pub async fn stop(&self) {
        {
            let mut state = self.state.lock().unwrap();
            state.draining = true;
            state.stopping = true;
        }
        self.drain().await;
    }

    async fn drain(&self) {
        let deadline = tokio::time::Instant::now() + self.config.drain_deadline;
        self.drain_vms().await;
        self.base_uploads.close();
        if tokio::time::timeout_at(deadline, self.base_uploads.wait())
            .await
            .is_err()
        {
            tracing::warn!(
                event = "sandboxd_drain_incomplete",
                "base uploads outlived the drain"
            );
        }
    }

    async fn drain_vms(&self) {
        let deadline = self.config.drain_deadline;
        tracing::info!(event = "sandboxd_draining", deadline_s = deadline.as_secs());
        if self.emptied(deadline).await {
            return;
        }
        let names: Vec<String> = self.state.lock().unwrap().vms.keys().cloned().collect();
        let retired = join_all(names.iter().map(|name| self.retire(name))).await;
        if retired
            .iter()
            .any(|retired| matches!(retired, Retired::Running))
        {
            tracing::warn!(
                event = "sandboxd_drain_incomplete",
                "VMs outlived the drain"
            );
        }
    }

    pub async fn maintain(self: Arc<Self>) {
        tokio::spawn(self.clone().report_usage_every(telemetry::USAGE_INTERVAL));
        let mut collect = tokio::time::interval(Duration::from_secs(60));
        loop {
            collect.tick().await;
            self.code.collect().await;
            match self.parked.collect().await {
                Ok(disk) => telemetry::node_capacity(&self.inventory(), self.config.cells, &disk),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "parked actors not collected");
                }
            }
        }
    }

    fn retiring(&self, name: &str) -> Retiring {
        let mut state = self.state.lock().unwrap();
        let Some(vm) = state.vms.get_mut(name) else {
            return Retiring::Unknown;
        };
        let first = !std::mem::replace(&mut vm.retiring, true);
        let Some(vmm) = &vm.vmm else {
            return Retiring::Starting;
        };
        if first {
            vmm.signals.stopping.cancel();
        }
        Retiring::Running(vmm.signals.clone(), first.then(|| vm.jail.clone()))
    }

    async fn emptied(&self, wait: Duration) -> bool {
        let emptied = tokio::time::timeout(wait, self.memory.emptied())
            .await
            .is_ok();
        if emptied {
            tracing::info!(event = "sandboxd_drained");
        }
        emptied
    }

    fn size(&self, resources: &ResourceLimits) -> VmSize {
        vm_size(&self.config, resources)
    }

    async fn prepare_size(&self, size: VmSize) {
        if let Err(error) = self.size_snapshots.prepare(&self.config, size).await {
            tracing::warn!(event = "firecracker_size_snapshot_not_prepared", size = %size.key(),
                error = %format!("{error:#}"), "size snapshot left to the size's first VM");
        }
    }

    fn reserve(&self, request: &CreateVm, size: VmSize) -> Result<Reserved, CreateError> {
        let mut state = self.state.lock().unwrap();
        if state.draining {
            return Err(CreateError::Unavailable("the node is draining"));
        }
        if self.disk_short() {
            return Err(CreateError::Unavailable("the node's disk is nearly full"));
        }
        if let Some(existing) = state.vms.get(&request.name) {
            if !existing.retiring {
                return Err(CreateError::Exists);
            }
            // The control plane replaces a VM it retired under the same name; the old one is still
            // cleaned up when its VMM exits.
            let old = state.vms.remove(&request.name).expect("checked above");
            state
                .vms
                .insert(format!("{}~retired-{}", request.name, old.cell), old);
        }
        let memory = self
            .memory
            .take(u64::from(size.memory_mib))
            .ok_or(CreateError::Unavailable("the node's VM memory is full"))?;
        let cpu = self
            .cpu
            .take(request.reserved_cpu_millis())
            .ok_or(CreateError::Unavailable(
                "the node's VM CPU is all reserved",
            ))?;
        let standby = state.standby.pop_front();
        if standby.is_some() {
            self.standby_wanted.notify_one();
        }
        let cell = match &standby {
            Some(standby) => standby.cell,
            None => state
                .free_cells
                .pop_front()
                .ok_or(CreateError::Unavailable("the node has no free VM cell"))?,
        };
        state.next_id += 1;
        let id = state.next_id;
        state.vms.insert(
            request.name.clone(),
            Vm {
                id,
                cell,
                _memory: memory,
                _cpu: cpu,
                actor: request.actor.clone(),
                jail: Jail::placeholder(&self.config.jails(), &jail_id(cell), cell),
                vmm: None,
                exit: ExitNote::default(),
                tasks: Vec::new(),
                retiring: false,
                cell_usec: None,
                memory: None,
                oom_kills: 0,
                furnished: false,
                slot_deferred: false,
            },
        );
        Ok(Reserved { id, cell, standby })
    }

    async fn start(
        self: &Arc<Self>,
        request: &CreateVm,
        size: VmSize,
        Reserved { id, cell, standby }: Reserved,
        assigned: bool,
    ) -> Result<SpareHandle> {
        let marks = Marks::start();
        let bundle = request
            .code
            .as_deref()
            .map(ActorBundle::decode)
            .transpose()?;
        if let Some(disk) = bundle.as_ref().and_then(|bundle| bundle.disk.as_ref()) {
            self.code.obtain(disk).await?;
        }
        let _permit = self.restores.acquire().await?;
        let queued = marks.lap();
        let (jail, standby_vmm) = self.jail(cell, standby).await?;
        let furnished = self
            .furnish_for(request, bundle.as_ref(), id, &jail, size, assigned)
            .await?;
        let token = token();
        let prepared = marks.lap();
        let vmm = self.launch(request, &jail, standby_vmm, cell, size).await?;
        let spawned = marks.lap();
        self.wire(request, id, &jail, vmm)?;
        let wired = marks.lap();
        let start = GuestStart {
            defer_mount: furnished.slot_deferred,
            token: &token,
            memory_max_bytes: executor_memory_max_bytes(&request.resources),
            code: furnished.code,
            timeout: self.config.ready_timeout,
        };
        let recording = !furnished.hot.exists();
        let (actor_started, starts) = std::sync::mpsc::channel();
        let hot = furnished.hot.clone();
        let recorded = load_snapshot(&jail, furnished.memory, Some(furnished.hot), starts).await?;
        let loaded = marks.lap();
        let steps = resume(&jail, start, &request.name).await?;
        let guest = marks.lap();
        if recording {
            tokio::spawn(stop_recording_once_started(jail.clone(), actor_started));
            if let Some(recorded) = recorded {
                tokio::spawn(self.size_snapshots.clone().share_hot(size, hot, recorded));
            }
        }
        tracing::info!(event = "firecracker_vm_marks", vm = %request.name,
            queued_ms = queued, prepared_ms = prepared, spawned_ms = spawned, wired_ms = wired,
            loaded_ms = loaded, guest_ms = guest, code_disk = furnished.code,
            guest_clock_ms = steps.clock_ms, guest_limit_ms = steps.limit_ms,
            guest_code_ms = steps.code_ms, guest_ready_ms = steps.ready_ms);
        Ok(self.handle(&request.name, cell, token))
    }

    async fn jail(&self, cell: u32, standby: Option<StandbyVmm>) -> Result<(Jail, Option<Child>)> {
        let (jail, vmm) = match standby.and_then(StandbyVmm::alive) {
            Some(standby) => (standby.jail, Some(standby.vmm)),
            None => (
                Jail::create(&self.config.jails(), &jail_id(cell), cell).await?,
                None,
            ),
        };
        jail.link(
            &self.config.local_images().join("rootfs.ext4"),
            "rootfs.ext4",
        )?;
        Ok((jail, vmm))
    }

    /// One start per actor at a time takes its parked disk, so two never share it.
    async fn furnish_for(
        &self,
        request: &CreateVm,
        bundle: Option<&ActorBundle>,
        id: u64,
        jail: &Jail,
        size: VmSize,
        assigned: bool,
    ) -> Result<Furnished> {
        self.exclusively(&request.actor, async {
            let parked = self.parked.take(&request.actor);
            let deferred = assigned && parked.is_none();
            let furnished = self.furnish(jail, size, parked, bundle, deferred).await;
            self.parked.discard(&request.actor).await;
            if let Some(vm) = self.state.lock().unwrap().vm_mut(id) {
                vm.furnished = true;
                vm.slot_deferred = deferred;
            }
            furnished
        })
        .await
    }

    async fn launch(
        &self,
        request: &CreateVm,
        jail: &Jail,
        standby_vmm: Option<Child>,
        cell: u32,
        size: VmSize,
    ) -> Result<Child> {
        let limits = Limits::actor(request, size.memory_mib + VMM_OVERHEAD_MIB);
        match standby_vmm {
            Some(vmm) => {
                jail.limit(&limits).await?;
                Ok(vmm)
            }
            None => jail.spawn(&self.config.images, cell, &limits).await,
        }
    }

    fn wire(
        self: &Arc<Self>,
        request: &CreateVm,
        id: u64,
        jail: &Jail,
        mut vmm: Child,
    ) -> Result<()> {
        let exit = relay_console(&mut vmm, &request.name);
        let source = LogSource::new(&request.name, &request.actor);
        let tasks = vec![AbortOnDropHandle::new(relay_host_logs(
            jail,
            exit.clone(),
            Some(source),
        )?)];
        self.attach(id, vmm, exit, tasks)
    }

    pub async fn keep_vmms_warm(self: Arc<Self>) {
        loop {
            let cell = {
                let mut state = self.state.lock().unwrap();
                match state.standby.len() < self.config.standby_vmms {
                    true => state.free_cells.pop_front(),
                    false => None,
                }
            };
            let Some(cell) = cell else {
                self.standby_wanted.notified().await;
                continue;
            };
            match self.standby_vmm(cell).await {
                Ok(standby) => self.state.lock().unwrap().standby.push_back(standby),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), cell, "standby VMM did not start");
                    self.state.lock().unwrap().free_cells.push_back(cell);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn standby_vmm(&self, cell: u32) -> Result<StandbyVmm> {
        let jail = Jail::create(&self.config.jails(), &jail_id(cell), cell).await?;
        let limits = Limits::idle(VMM_OVERHEAD_MIB);
        let vmm = jail.spawn(&self.config.images, cell, &limits).await?;
        Ok(StandbyVmm { cell, jail, vmm })
    }

    async fn furnish(
        &self,
        jail: &Jail,
        size: VmSize,
        parked: Option<PathBuf>,
        bundle: Option<&ActorBundle>,
        slot_deferred: bool,
    ) -> Result<Furnished> {
        let code = self.code.link_into(
            &self.config,
            jail,
            bundle.and_then(|bundle| bundle.disk.as_ref()),
        )?;
        let snapshot = self.size_snapshots.link(&self.config, size, jail).await?;
        let disk = match parked {
            Some(disk) => disk,
            None => self.disks.take().await?,
        };
        jail.adopt(&disk, SLOT).await?;
        jail.adopt(&self.scratch.take().await?, SCRATCH).await?;
        Ok(Furnished {
            memory: snapshot.memory,
            hot: snapshot.hot,
            code,
            slot_deferred,
        })
    }

    /// Gives a VM started with its slot deferred the disk its assignment's actor needs, then has
    /// its guest mount it. A blank disk stays when there is nothing to restore or the restore
    /// fails, and the host restores in the VM instead.
    pub fn supply_slot(self: &Arc<Self>, name: &str, environment: &HashMap<String, String>) {
        let jail = {
            let mut state = self.state.lock().unwrap();
            let Some(vm) = state.vms.get_mut(name) else {
                return;
            };
            if !std::mem::take(&mut vm.slot_deferred) {
                return;
            }
            vm.jail.clone()
        };
        let source = RestoreSource::from_assignment(environment);
        let (vms, name) = (self.clone(), name.to_owned());
        tokio::spawn(async move { vms.supply(&jail, &name, source).await });
    }

    async fn supply(&self, jail: &Jail, name: &str, source: Option<RestoreSource>) {
        let started = Instant::now();
        let restored = match source {
            Some(source) => match self.swap_in_restored(jail, name, source).await {
                Ok(()) => true,
                Err(error) => {
                    tracing::warn!(event = "firecracker_node_restore_failed", vm = %name,
                        error = %format!("{error:#}"), "the host restores its actor instead");
                    false
                }
            },
            None => false,
        };
        match jail.guest(json!({"op": "mount"})).await {
            Ok(_) => tracing::info!(event = "firecracker_slot_supplied", vm = %name, restored,
                duration_ms = started.elapsed().as_secs_f64() * 1000.0),
            Err(error) => tracing::warn!(event = "firecracker_slot_mount_failed", vm = %name,
                error = %format!("{error:#}")),
        }
    }

    /// Parking takes the slot by its usual name, so the restored disk takes it once attached.
    async fn swap_in_restored(&self, jail: &Jail, name: &str, source: RestoreSource) -> Result<()> {
        let blank = self.disks.take().await?;
        let disk = self.node_restores.disk(name, source, blank).await?;
        jail.adopt(&disk.image(), RESTORED_SLOT).await?;
        let drive = json!({"drive_id": "slot", "path_on_host": RESTORED_SLOT});
        jail.api("PATCH", "/drives/slot", drive).await?;
        tokio::fs::rename(jail.path(RESTORED_SLOT), jail.path(SLOT)).await?;
        Ok(())
    }

    fn attach(
        self: &Arc<Self>,
        id: u64,
        vmm: Child,
        exit: ExitNote,
        tasks: Vec<AbortOnDropHandle<()>>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let vm = state.vm_mut(id).context("VM retired while starting")?;
        vm.vmm = Some(self.watch(id, vmm));
        vm.oom_kills = crate::host::executor_cgroup::oom_kills(&vm.jail.cgroup());
        vm.exit = exit;
        vm.tasks = tasks;
        ensure!(!vm.retiring, "VM retired while starting");
        Ok(())
    }

    fn superseded(&self, name: &str, actor: &ActorKey) -> bool {
        self.state
            .lock()
            .unwrap()
            .vms
            .iter()
            .any(|(other, vm)| other != name && vm.actor == *actor && vm.furnished && !vm.retiring)
    }

    async fn exclusively<T>(&self, actor: &ActorKey, work: impl Future<Output = T>) -> T {
        let result = {
            let _held = self.lock_actor(actor).await;
            work.await
        };
        self.actors
            .lock()
            .unwrap()
            .retain(|_, lock| Arc::strong_count(lock) > 1);
        result
    }

    async fn lock_actor(&self, actor: &ActorKey) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = self
            .actors
            .lock()
            .unwrap()
            .entry(actor.clone())
            .or_default()
            .clone();
        lock.lock_owned().await
    }

    /// The actor's parked files went into the jail and go with it; its next wake restores from GCS.
    async fn abandon(&self, id: u64) {
        let vm = self.state.lock().unwrap().remove(id);
        if let Some((_, mut vm)) = vm {
            if let Some(vmm) = vm.vmm.take() {
                vmm.signals.kill.cancel();
                let _ = vmm.exited.await;
            }
            self.dispose(vm).await;
        }
    }

    fn watch(self: &Arc<Self>, id: u64, mut process: Child) -> Vmm {
        let signals = Signals::default();
        let (vms, watched) = (self.clone(), signals.clone());
        let exited = tokio::spawn(async move {
            let overdue = async {
                watched.stopping.cancelled().await;
                tokio::time::sleep(STOP_GRACE).await;
            };
            tokio::select! {
                _ = process.wait() => {}
                () = watched.kill.cancelled() => {
                    let _ = process.kill().await;
                }
                () = overdue => {
                    let _ = process.kill().await;
                }
            }
            vms.reap(id).await;
            watched.reaped.cancel();
        });
        Vmm { signals, exited }
    }

    async fn reap(&self, id: u64) {
        let exited = self.state.lock().unwrap().remove(id);
        if let Some((sandbox, vm)) = exited {
            self.finish(vm, sandbox).await;
        }
    }

    async fn finish(&self, vm: Vm, sandbox: String) {
        vm.exit.settle(EXIT_NOTE_GRACE).await;
        let exit = classify(
            vm.retiring,
            vm.exit.reason().as_deref(),
            crate::host::executor_cgroup::oom_kills(&vm.jail.cgroup()) > vm.oom_kills,
        );
        tracing::info!(event = "firecracker_vm_exited", vm = %sandbox, exit = ?exit,
            retired = vm.retiring);
        let kept = match &exit {
            Exit::Unmounted => self.park(&vm, &sandbox).await,
            Exit::Failed => {
                self.telemetry
                    .killed(&vm.actor, &sandbox, KillReason::Killed);
                self.park(&vm, &sandbox).await
            }
            Exit::Killed(reason) => {
                self.telemetry.killed(&vm.actor, &sandbox, *reason);
                Ok(())
            }
            Exit::Retired => Ok(()),
        };
        if let Err(error) = kept {
            tracing::warn!(error = %format!("{error:#}"), vm = %sandbox, "idle actor not kept");
        }
        self.dispose(vm).await;
    }

    async fn park(&self, vm: &Vm, sandbox: &str) -> Result<()> {
        let held = self.lock_actor(&vm.actor).await;
        ensure!(
            !self.superseded(sandbox, &vm.actor),
            "a newer VM of the actor started"
        );
        let parked = self.parked.park(&vm.actor, &vm.jail.path(SLOT)).await?;
        if let Some(disk) = parked {
            self.bases
                .upload(&self.base_uploads, vm.actor.clone(), disk, held);
        }
        Ok(())
    }

    /// Runs once the VM's VMM has exited.
    async fn dispose(&self, mut vm: Vm) {
        vm.tasks.clear();
        vm.jail.remove().await;
        super::jail::forget_connections(vm.cell).await;
        self.state.lock().unwrap().free_cells.push_back(vm.cell);
        self.standby_wanted.notify_one();
    }

    async fn report_usage_every(self: Arc<Self>, every: Duration) {
        let mut usage = tokio::time::interval(every);
        usage.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            usage.tick().await;
            self.report_usage().await;
        }
    }

    async fn report_usage(&self) {
        let (asked, quiet) = self.usage_reads();
        let measured = join_all(asked.into_iter().map(|((name, cores), jail)| async move {
            let usage = tokio::time::timeout(USAGE_TIMEOUT, jail.guest(json!({"op": "usage"})));
            Some((name, cores, usage.await.ok()?.ok()?))
        }))
        .await;
        let measured: Vec<_> = measured.into_iter().flatten().collect();
        self.build_requested_bases(&measured);
        let samples = self.samples(measured, quiet);
        if let Err(error) = self.telemetry.usage(samples).await {
            tracing::warn!(error = %format!("{error:#}"), "VM usage not reported");
        }
    }

    fn build_requested_bases(&self, measured: &[(String, Option<f64>, serde_json::Value)]) {
        for (name, _, usage) in measured {
            let Some(request) = usage.get("base").filter(|base| !base.is_null()) else {
                continue;
            };
            let Some(actor) = self
                .state
                .lock()
                .unwrap()
                .vms
                .get(name)
                .map(|vm| vm.actor.clone())
            else {
                continue;
            };
            let (restores, bases) = (self.node_restores.clone(), self.bases.clone());
            let request = request.clone();
            self.base_uploads.spawn(async move {
                if let Err(error) = restores.base(&actor, request, &bases).await {
                    tracing::warn!(event = "firecracker_node_base_failed",
                        error = %format!("{error:#}"));
                }
            });
        }
    }

    /// Every VM's CPU comes from its cell; only a guest that ran is asked for its memory.
    fn usage_reads(&self) -> (Vec<(CellCores, Jail)>, Vec<CellCores>) {
        let now = Instant::now();
        let (mut asked, mut quiet) = (Vec::new(), Vec::new());
        let mut state = self.state.lock().unwrap();
        for (name, vm) in state.vms.iter_mut().filter(|(_, vm)| vm.vmm.is_some()) {
            let used = telemetry::cpu_usec(&vm.jail.cgroup());
            let ran = vm
                .cell_usec
                .zip(used)
                .map(|((before, at), used)| (used.saturating_sub(before), at));
            vm.cell_usec = used.map(|used| (used, now));
            let cores = ran
                .map(|(usec, at)| usec as f64 / now.duration_since(at).as_micros().max(1) as f64);
            match ran.is_some_and(|(usec, _)| usec < IDLE_CELL_USEC) && vm.memory.is_some() {
                true => quiet.push((name.clone(), cores)),
                false => asked.push(((name.clone(), cores), vm.jail.clone())),
            }
        }
        (asked, quiet)
    }

    fn samples(
        &self,
        measured: Vec<(String, Option<f64>, serde_json::Value)>,
        quiet: Vec<CellCores>,
    ) -> Vec<Sample> {
        let mut state = self.state.lock().unwrap();
        for (sandbox, _, usage) in &measured {
            let (Some(vm), Some(memory_bytes)) =
                (state.vms.get_mut(sandbox), usage["memory_bytes"].as_u64())
            else {
                continue;
            };
            vm.memory = Some((memory_bytes, usage["memory_peak_bytes"].as_u64()));
        }
        let read = measured
            .into_iter()
            .map(|(sandbox, cores, _)| (sandbox, cores));
        read.chain(quiet)
            .filter_map(|(sandbox, cores)| {
                let (memory_bytes, memory_peak_bytes) = state.vms.get(&sandbox)?.memory?;
                Some(Sample {
                    sandbox,
                    memory_bytes,
                    memory_peak_bytes,
                    cores,
                })
            })
            .collect()
    }

    fn handle(&self, name: &str, cell: u32, token: String) -> SpareHandle {
        let address = &self.config.pod_ip;
        let port = self
            .config
            .bind
            .rsplit_once(':')
            .map_or("7200", |(_, port)| port);
        SpareHandle {
            control_route: format!("http://{address}:{}", 20001 + 2 * cell),
            control_token: token,
            name: name.into(),
            resource_id: format!("{address}:{port}/{name}"),
            route: format!("http://{address}:{}", 20000 + 2 * cell),
            canonical_region: String::new(),
            node: self.config.node.clone(),
        }
    }
}

/// A VM's sandbox name and the cores its cell used since the last sample.
type CellCores = (String, Option<f64>);

struct Reserved {
    id: u64,
    cell: u32,
    standby: Option<StandbyVmm>,
}

impl State {
    fn vm_mut(&mut self, id: u64) -> Option<&mut Vm> {
        self.vms.values_mut().find(|vm| vm.id == id)
    }

    fn remove(&mut self, id: u64) -> Option<(String, Vm)> {
        let name = self.vms.iter().find(|(_, vm)| vm.id == id)?.0.clone();
        self.vms.remove_entry(&name)
    }
}

pub(super) struct Budget {
    limit: u64,
    used: tokio::sync::watch::Sender<u64>,
}

pub(super) struct Lease {
    budget: Arc<Budget>,
    amount: u64,
}

impl Budget {
    pub fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: tokio::sync::watch::Sender::new(0),
        })
    }

    pub fn take(self: &Arc<Self>, amount: u64) -> Option<Lease> {
        let mut taken = false;
        self.used.send_if_modified(|used| {
            taken = *used + amount <= self.limit;
            if taken {
                *used += amount;
            }
            taken
        });
        taken.then(|| Lease {
            budget: self.clone(),
            amount,
        })
    }

    pub fn used(&self) -> u64 {
        *self.used.borrow()
    }

    async fn emptied(&self) {
        let _ = self.used.subscribe().wait_for(|used| *used == 0).await;
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.budget.used.send_modify(|used| *used -= self.amount);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Retired {
    Stopped,
    Running,
    Unknown,
}

enum Retiring {
    Unknown,
    Starting,
    Running(Signals, Option<Jail>),
}

pub(super) enum CreateError {
    Exists,
    Unavailable(&'static str),
    Failed(anyhow::Error),
}

pub(super) async fn load_snapshot(
    jail: &Jail,
    memory: Option<File>,
    hot: Option<PathBuf>,
    actor_started: std::sync::mpsc::Receiver<()>,
) -> Result<Option<tokio::sync::oneshot::Receiver<()>>> {
    let (memory, served) = match memory {
        Some(memory) => {
            let served = super::page_faults::serve(jail, memory, hot, actor_started)?;
            (
                json!({"backend_type": "Uffd", "backend_path": super::page_faults::SOCKET}),
                Some(served),
            )
        }
        None => (
            json!({"backend_type": "File", "backend_path": "memory"}),
            None,
        ),
    };
    load(jail, memory).await?;
    let Some(served) = served else {
        return Ok(None);
    };
    served.started.await.context("VM memory not served")?;
    Ok(Some(served.recorded))
}

/// The default size and the common memory sizes above it, pulled at start and never evicted.
fn startup_sizes(config: &SandboxdConfig) -> Vec<VmSize> {
    let default = &config.default_resources;
    let common = STARTUP_MEMORY_MIB.map(|memory_mib| ResourceLimits {
        memory_mib,
        memory_limit_mib: Some(memory_mib),
        ..default.clone()
    });
    std::iter::once(default.clone())
        .chain(common)
        .map(|resources| vm_size(config, &resources))
        .collect()
}

fn vm_size(config: &SandboxdConfig, resources: &ResourceLimits) -> VmSize {
    VmSize::of(resources).uncapped(resources, config.uncapped_vcpus)
}

async fn load(jail: &Jail, memory: serde_json::Value) -> Result<()> {
    let loaded = jail
        .api(
            "PUT",
            "/snapshot/load",
            json!({
                "snapshot_path": "vmstate",
                "mem_backend": memory,
                "resume_vm": true,
            }),
        )
        .await;
    loaded.map(drop)
}

struct Furnished {
    memory: Option<File>,
    hot: PathBuf,
    code: bool,
    slot_deferred: bool,
}

struct GuestStart<'a> {
    defer_mount: bool,
    token: &'a str,
    memory_max_bytes: u64,
    code: bool,
    timeout: Duration,
}

#[derive(Default)]
struct GuestSteps {
    clock_ms: f64,
    limit_ms: f64,
    code_ms: f64,
    ready_ms: f64,
}

async fn resume(jail: &Jail, start: GuestStart<'_>, name: &str) -> Result<GuestSteps> {
    let reply = jail
        .guest(json!({
            "op": "resume",
            "realtime_ns": now_ns()?,
            "entropy": entropy()?,
            "memory_max_bytes": start.memory_max_bytes,
            "code": start.code,
            "defer_mount": start.defer_mount,
            "token": start.token,
            "await_s": start.timeout.as_secs_f64(),
        }))
        .await?;
    correct_clock(jail, &reply, name).await?;
    let step = |key: &str| reply[key].as_f64().unwrap_or(f64::NAN);
    Ok(GuestSteps {
        clock_ms: step("clock_ms"),
        limit_ms: step("limit_ms"),
        code_ms: step("code_ms"),
        ready_ms: step("ready_ms"),
    })
}

async fn stop_recording_once_started(jail: Jail, actor_started: std::sync::mpsc::Sender<()>) {
    let waiting = json!({"op": "started", "await_s": super::page_faults::RECORDING.as_secs_f64()});
    let _ = jail.guest(waiting).await;
    let _ = actor_started.send(());
}

/// The clock a guest was given lagged by the time its request took to arrive; sets it again now
/// that the guest runs.
async fn correct_clock(jail: &Jail, reply: &serde_json::Value, name: &str) -> Result<()> {
    let now = now_ns()?;
    if let Some(guest) = reply["realtime_ns"].as_u64() {
        let offset_ms = (guest as f64 - now as f64) / 1e6;
        tracing::info!(event = "firecracker_guest_clock", vm = %name, offset_ms);
    }
    jail.guest(json!({"op": "clock", "realtime_ns": now_ns()?}))
        .await?;
    Ok(())
}

pub(super) fn now_ns() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64)
}

pub(super) fn entropy() -> Result<String> {
    let mut entropy = [0u8; 64];
    aws_lc_rs::rand::fill(&mut entropy).map_err(|_| anyhow::anyhow!("entropy unavailable"))?;
    Ok(entropy.iter().map(|byte| format!("{byte:02x}")).collect())
}

async fn stop_host(vm: &str, jail: &Jail) -> bool {
    let asked = tokio::time::timeout(USAGE_TIMEOUT, jail.guest(json!({"op": "stop"})));
    let asked = matches!(asked.await, Ok(Ok(_)));
    if !asked {
        tracing::warn!(vm, "host not asked to stop");
    }
    asked
}

pub(super) fn classify(retiring: bool, note: Option<&str>, host_oom: bool) -> Exit {
    if retiring {
        return match note.is_some_and(|note| note.contains("unmounted")) {
            true => Exit::Unmounted,
            false => Exit::Retired,
        };
    }
    if host_oom {
        return Exit::Killed(KillReason::OutOfMemory);
    }
    match note {
        Some(note) if note.starts_with("out_of_memory") => Exit::Killed(KillReason::OutOfMemory),
        Some(note) if note.contains("unmounted") => match note.starts_with("failed") {
            true => Exit::Failed,
            false => Exit::Unmounted,
        },
        Some(_) | None => Exit::Killed(KillReason::Killed),
    }
}

impl StandbyVmm {
    fn alive(mut self) -> Option<Self> {
        matches!(self.vmm.try_wait(), Ok(None)).then_some(self)
    }
}

struct Marks(std::sync::Mutex<Instant>);

impl Marks {
    fn start() -> Self {
        Self(std::sync::Mutex::new(Instant::now()))
    }

    fn lap(&self) -> f64 {
        let mut last = self.0.lock().unwrap();
        let lap = last.elapsed().as_secs_f64() * 1000.0;
        *last = Instant::now();
        lap
    }
}

/// Jails are named by cell, not by VM: socket paths in them must stay under 108 bytes.
pub(super) fn jail_id(cell: u32) -> String {
    format!("vm{cell}")
}

fn token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

impl std::fmt::Display for CreateError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exists => formatter.write_str("VM exists"),
            Self::Unavailable(reason) => formatter.write_str(reason),
            Self::Failed(error) => write!(formatter, "{error:#}"),
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/vms.rs"]
mod tests;
