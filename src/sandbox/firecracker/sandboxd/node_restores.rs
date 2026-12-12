//! An assigned VM whose actor has no parked disk here resumes with its slot unmounted. sandboxd
//! mounts a blank slot disk, restores the actor at its claimed head into it, parked as the guest's
//! cache keeps it, and swaps that disk in before the guest mounts it; the host reopens it like any parked
//! database. The restore's downloads use the node's memory, never the VM's. A busy session's
//! host asks for bases the same way, so a long session leaves little for its next restore.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use tokio::process::Command;

use super::bases::ParkedBases;
use crate::{
    actor::ActorKey,
    bucket::access::{BucketLocation, HostStorageConfig},
    node_cache::{ParkedRestores, SlotRestore, SlotStorage},
    ownership::ActorClaim,
    storage::SnapshotRef,
};

/// Well within the claim's lease, which the host renews only once it activates; a slower restore
/// gives way to the host's own.
const DEADLINE: Duration = Duration::from_secs(40);
const CONCURRENT_RESTORES: usize = 4;
const CONCURRENT_BASES: usize = 2;

pub(super) struct NodeRestores {
    restores: ParkedRestores,
    wakes: tokio::sync::Semaphore,
    /// Their own budget, so bases never hold up a wake.
    bases: tokio::sync::Semaphore,
    directory: PathBuf,
}

/// What an assignment says about restoring its actor; it holds the host's tokens.
pub(super) struct RestoreSource {
    actor: ActorKey,
    head: SnapshotRef,
    storage: SlotStorage,
}

/// A directory of the node's own, deleted with whatever was not moved out of it.
pub(super) struct Work {
    work: Option<tempfile::TempDir>,
}

impl RestoreSource {
    /// `None` for a new actor, or for storage the node does not restore.
    pub fn from_assignment(environment: &HashMap<String, String>) -> Option<Self> {
        let parse = |name: &str| environment.get(name).map(|value| value.as_str());
        let actor: ActorKey = serde_json::from_str(parse("DURABLE_ACTORS_ACTOR")?).ok()?;
        let claim: ActorClaim =
            serde_json::from_str(parse("DURABLE_ACTORS_OWNERSHIP_CLAIM")?).ok()?;
        let config: HostStorageConfig =
            serde_json::from_str(parse("DURABLE_ACTORS_RUNTIME_CONFIG")?).ok()?;
        let BucketLocation::Gcs { bucket, .. } = config.bucket else {
            return None;
        };
        config.persistence.rapid_settings()?;
        if claim.record.actor != actor {
            return None;
        }
        Some(Self {
            actor,
            head: claim.record.base?,
            storage: SlotStorage {
                bucket,
                persistence: config.persistence,
                access_token: config.tokens?.state.access_token,
                control_plane_token: environment.get("DURABLE_ACTORS_HOST_TOKEN").cloned(),
            },
        })
    }
}

impl NodeRestores {
    pub fn new(directory: PathBuf, control_plane_url: String) -> Self {
        Self {
            restores: ParkedRestores::new(Some(control_plane_url)),
            wakes: tokio::sync::Semaphore::new(CONCURRENT_RESTORES),
            bases: tokio::sync::Semaphore::new(CONCURRENT_BASES),
            directory,
        }
    }

    /// Clears what a previous process left.
    pub async fn prepare(&self) -> Result<()> {
        if tokio::fs::try_exists(&self.directory).await? {
            tokio::fs::remove_dir_all(&self.directory).await?;
        }
        Ok(())
    }

    /// `blank`, a blank slot disk, holding the actor parked at its head.
    pub async fn disk(&self, name: &str, source: RestoreSource, blank: PathBuf) -> Result<Work> {
        let started = Instant::now();
        let _permit = self.wakes.acquire().await?;
        let disk = self.work().await?;
        tokio::fs::rename(&blank, disk.image()).await?;
        let mounted = LoopMount::mount(&disk.image(), &disk.path().join("root")).await?;
        let restore =
            self.restores
                .park_under(&mounted.point, &source.actor, source.storage, source.head);
        let restored = tokio::time::timeout(DEADLINE, restore).await;
        mounted.unmount().await?;
        let restored = restored.context("node restore ran out of time")??;
        tracing::info!(event = "firecracker_node_restored", vm = %name,
            txid = restored.txid, source = %restored.source, base_bytes = restored.base_bytes,
            duration_ms = elapsed_ms(started));
        Ok(disk)
    }

    /// Uploads `actor`'s database at the head its host asked for as a base. The host's tokens
    /// read only its own actor's history, so the request can name no other.
    pub async fn base(
        &self,
        actor: &ActorKey,
        request: serde_json::Value,
        uploads: &ParkedBases,
    ) -> Result<()> {
        let request: SlotRestore = serde_json::from_value(request)?;
        let head = request.head.clone();
        ensure!(
            crate::storage_paths::actor_from_snapshot(&head.object)? == *actor,
            "the base request names another actor"
        );
        let _permit = self.bases.acquire().await?;
        let started = Instant::now();
        let work = self.work().await?;
        let (file, restored) = self
            .restores
            .restore_into(work.path(), actor, request)
            .await?;
        let restore_ms = elapsed_ms(started);
        uploads.upload_restored(&file, &head, restored.txid).await;
        tracing::info!(event = "firecracker_node_base_built", state_version = head.state_version,
            source = %restored.source, restore_ms, duration_ms = elapsed_ms(started));
        Ok(())
    }

    async fn work(&self) -> Result<Work> {
        tokio::fs::create_dir_all(&self.directory).await?;
        Ok(Work {
            work: Some(tempfile::TempDir::new_in(&self.directory)?),
        })
    }
}

impl Work {
    pub fn path(&self) -> &std::path::Path {
        self.work.as_ref().expect("held until dropped").path()
    }

    pub fn image(&self) -> PathBuf {
        self.path().join("slot.img")
    }
}

/// Deleting a restored database can take a while, so it runs off the async workers.
impl Drop for Work {
    fn drop(&mut self) {
        let work = self.work.take();
        tokio::task::spawn_blocking(move || drop(work));
    }
}

fn elapsed_ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

/// A disk image mounted through a loop device that bypasses the node's page cache, so writes
/// through it run at the disk's own speed.
struct LoopMount {
    device: String,
    point: PathBuf,
}

impl LoopMount {
    async fn mount(image: &Path, point: &Path) -> Result<Self> {
        tokio::fs::create_dir_all(point).await?;
        let mut attach = Command::new("losetup");
        attach
            .args(["--find", "--show", "--direct-io=on"])
            .arg(image);
        let mounted = Self {
            device: run(&mut attach).await?.trim().to_owned(),
            point: point.to_owned(),
        };
        let mut mount = Command::new("mount");
        mount
            .args(["-t", "ext4", "-o", "noatime", &mounted.device])
            .arg(point);
        if let Err(error) = run(&mut mount).await {
            let _ = run(Command::new("losetup").args(["-d", &mounted.device])).await;
            return Err(error.context(format!("mount {}", image.display())));
        }
        Ok(mounted)
    }

    /// A restore abandoned midway may still hold files, so the unmount then waits for them.
    async fn unmount(self) -> Result<()> {
        if run(Command::new("umount").arg(&self.point)).await.is_err() {
            run(Command::new("umount").arg("--lazy").arg(&self.point)).await?;
        }
        run(Command::new("losetup").args(["-d", &self.device])).await?;
        Ok(())
    }
}

async fn run(command: &mut Command) -> Result<String> {
    let output = command.output().await.context("run a disk command")?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8(output.stdout)?)
}
