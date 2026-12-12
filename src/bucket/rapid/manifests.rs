//! Where a Rapid installation records each log segment's manifest, which is how readers find the
//! segments of an owner epoch.

use super::*;
use crate::actor::ActorKey;
use futures_util::{StreamExt, TryStreamExt, stream};
use std::collections::BTreeSet;

mod moving;
mod postgres;

pub(crate) use moving::MovingManifests;
pub(super) use moving::segment_id;
pub(crate) use postgres::PostgresManifests;

/// Owner epochs a store lists at once.
const CONCURRENT_EPOCHS: usize = 64;

#[async_trait]
pub(crate) trait ManifestStore: Send + Sync {
    /// Records `manifest`; false when its segment already has another one.
    async fn publish(&self, manifest: &Manifest) -> Result<bool>;
    /// What each of `actor`'s owner `epochs` holds, in their order.
    async fn list(&self, actor: &ActorKey, epochs: &[u64]) -> Result<Vec<EpochListing>>;
}

/// The log segments of one owner epoch.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct EpochListing {
    /// Archive keys under the epoch: manifests stored as objects, and the batches, markers and
    /// indexes hosts wrote before SQLite bases.
    pub keys: BTreeSet<String>,
    /// Manifests the store returned whole; readers fetch the others by key.
    pub manifests: Vec<Manifest>,
}

impl EpochListing {
    /// Every segment's manifest key, with the manifest when the listing holds it.
    pub(super) fn segments(&self) -> Result<BTreeMap<String, Option<Manifest>>> {
        let mut segments: BTreeMap<_, _> = self
            .keys
            .iter()
            .filter(|key| key.ends_with(".manifest"))
            .map(|key| (key.clone(), None))
            .collect();
        for manifest in &self.manifests {
            segments.insert(manifest.key()?, Some(manifest.clone()));
        }
        Ok(segments)
    }

    /// Segments holding no version above `floor`: each ends before the next listed segment starts.
    /// The last one, and any listed only by key, may hold anything.
    pub(super) fn segments_through(&self, floor: u64) -> BTreeSet<String> {
        let starts: BTreeSet<u64> = self.manifests.iter().map(|m| m.first_version).collect();
        self.manifests
            .iter()
            .filter(|manifest| {
                starts
                    .range(manifest.first_version + 1..)
                    .next()
                    .is_some_and(|next| *next <= floor.saturating_add(1))
            })
            .filter_map(|manifest| manifest.key().ok())
            .collect()
    }
}

/// Manifests as objects in the archive bucket, next to the segments' legacy batches.
pub(crate) struct ArchiveManifests(Arc<dyn Bucket>);

impl ArchiveManifests {
    pub(crate) fn new(archive: Arc<dyn Bucket>) -> Self {
        Self(archive)
    }
}

#[async_trait]
impl ManifestStore for ArchiveManifests {
    async fn publish(&self, manifest: &Manifest) -> Result<bool> {
        replace(
            self.0.as_ref(),
            &manifest.key()?,
            None,
            crate::payload::encode(manifest)?,
        )
        .await
    }

    async fn list(&self, actor: &ActorKey, epochs: &[u64]) -> Result<Vec<EpochListing>> {
        stream::iter(epochs.to_vec())
            .map(|epoch| async move {
                let keys = self.0.list(&epoch_prefix(actor, epoch)?).await?;
                anyhow::Ok(EpochListing {
                    keys: keys.into_iter().collect(),
                    manifests: Vec::new(),
                })
            })
            .buffered(CONCURRENT_EPOCHS)
            .try_collect()
            .await
    }
}

/// Manifests kept by the control plane, which a host reaches with its own actor's scope.
pub(crate) struct ControlPlaneManifests(Arc<crate::control_plane::ControlPlaneClient>);

impl ControlPlaneManifests {
    pub(crate) fn new(client: Arc<crate::control_plane::ControlPlaneClient>) -> Self {
        Self(client)
    }
}

#[async_trait]
impl ManifestStore for ControlPlaneManifests {
    async fn publish(&self, manifest: &Manifest) -> Result<bool> {
        self.0.publish_log_manifest(manifest.clone()).await
    }

    async fn list(&self, actor: &ActorKey, epochs: &[u64]) -> Result<Vec<EpochListing>> {
        let listed = self
            .0
            .list_log_manifests(actor.clone(), epochs.to_vec())
            .await?;
        ensure!(listed.len() == epochs.len(), "incomplete manifest listing");
        Ok(listed)
    }
}

/// Whether an archive key is a batch, marker or index, which hosts wrote before SQLite bases. Sealed
/// heads and checkpoints share the prefix but are listed with the snapshots.
fn legacy(key: &str) -> bool {
    [".batch", ".replicated", ".closed", ".idx"]
        .iter()
        .any(|suffix| key.ends_with(suffix))
}

/// The archive prefix of every object `actor` keeps under owner `epoch`.
pub(super) fn epoch_prefix(actor: &ActorKey, epoch: u64) -> Result<String> {
    object_name(&format!(
        "{}{epoch:032x}/",
        crate::storage_paths::snapshots(actor)?
    ))
}

/// The actor and owner epoch of a logical epoch prefix such as a stream's.
pub(super) fn parse_epoch_prefix(prefix: &str) -> Result<(ActorKey, u64)> {
    let trimmed = prefix.strip_suffix('/').unwrap_or(prefix);
    let (_, epoch) = trimmed.rsplit_once('/').context("invalid epoch prefix")?;
    let actor = crate::storage_paths::actor_from_snapshot(&format!("{trimmed}/1.json"))?;
    let epoch = u64::from_str_radix(epoch, 16).context("invalid owner epoch")?;
    ensure!(
        format!("{}{epoch:032x}", crate::storage_paths::snapshots(&actor)?) == trimmed,
        "invalid epoch prefix"
    );
    Ok((actor, epoch))
}
