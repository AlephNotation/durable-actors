//! An assigned VM whose actor has no parked disk here resumes with its slot unmounted. sandboxd
//! restores the actor at its claimed head into a new slot disk, parked as the guest's cache keeps
//! it, and swaps that disk in before the guest mounts it; the host reopens it like any parked
//! database. The restore's downloads use the node's memory, never the VM's.

use std::{
    collections::HashMap,
    path::PathBuf,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};

use super::disks::format_slot_from;
use crate::{
    actor::ActorKey,
    bucket::access::{BucketLocation, HostStorageConfig},
    node_cache::{ParkedRestores, SlotStorage},
    ownership::ActorClaim,
    storage::SnapshotRef,
};

/// Well within the claim's lease, which the host renews only once it activates; a slower restore
/// gives way to the host's own.
const DEADLINE: Duration = Duration::from_secs(40);

pub(super) struct NodeRestores {
    restores: ParkedRestores,
    directory: PathBuf,
}

/// What an assignment says about restoring its actor; it holds the host's tokens.
pub(super) struct RestoreSource {
    actor: ActorKey,
    head: SnapshotRef,
    storage: SlotStorage,
}

/// A slot disk in the node's own directory, deleted with it unless moved out first.
pub(super) struct SlotDisk {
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
            restores: ParkedRestores::new(directory.join("staging"), Some(control_plane_url)),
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

    pub async fn disk(&self, name: &str, source: RestoreSource) -> Result<SlotDisk> {
        let started = Instant::now();
        tokio::fs::create_dir_all(&self.directory).await?;
        let work = tempfile::TempDir::new_in(&self.directory)?;
        let tree = work.path().join("tree");
        let disk = SlotDisk { work: Some(work) };
        let restore = self
            .restores
            .park_under(&tree, &source.actor, source.storage, source.head);
        let restored = tokio::time::timeout(DEADLINE, restore)
            .await
            .context("node restore ran out of time")??;
        let restored_ms = elapsed_ms(started);
        format_slot_from(&disk.image(), &tree).await?;
        tracing::info!(event = "firecracker_node_restored", vm = %name,
            txid = restored.txid, source = %restored.source, base_bytes = restored.base_bytes,
            restore_ms = restored_ms, image_ms = elapsed_ms(started) - restored_ms);
        Ok(disk)
    }
}

impl SlotDisk {
    pub fn image(&self) -> PathBuf {
        let work = self.work.as_ref().expect("held until dropped");
        work.path().join("slot.img")
    }
}

/// Deleting a restored database can take a while, so it runs off the async workers.
impl Drop for SlotDisk {
    fn drop(&mut self) {
        let work = self.work.take();
        tokio::task::spawn_blocking(move || drop(work));
    }
}

fn elapsed_ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}
