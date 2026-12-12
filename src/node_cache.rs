use std::{future::Future, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use tokio::net::TcpListener;

mod bases;
mod client;
mod keys;
mod restores;
mod server;
mod slots;
mod store;

pub(crate) use bases::upload as upload_base;
pub(crate) use client::{NodeCacheClient, NodeCacheConnection};
pub(crate) use restores::{SlotRestore, SlotRestored, SlotStorage};
pub(crate) use slots::{SlotFile, due_base};

const MAX_ENTRY_BYTES: u64 = 512 * 1024 * 1024;
/// tokio reads a file through one thread-pool hop per chunk, which at `ReaderStream`'s 4 KiB
/// default took most of a transfer. Chunks larger than this are no faster and hold more memory.
const FILE_CHUNK_BYTES: usize = 256 * 1024;
/// Each indexed entry holds about 350 bytes of memory, so this default fits a 256 MiB cache pod.
const DEFAULT_MAX_ENTRIES: u64 = 500_000;
const LOCAL_CAPACITY_BYTES: u64 = 10 * 1024 * 1024 * 1024;

pub async fn serve_node_cache(shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
    let config = NodeCacheConfig::from_lookup(|name| std::env::var(name).ok())?;
    let store = Arc::new(
        store::DiskStore::open(
            config.directory.clone(),
            config.capacity_bytes,
            config.max_entries,
        )
        .await?,
    );
    // One client for the node's own base uploads and prepared downloads, with a transfer for each.
    let bucket = match &config.base_bucket {
        Some(name) => Some(base_bucket(name).await?),
        None => None,
    };
    let slots = Arc::new(
        slots::SqliteSlots::open(
            config.directory,
            config.pods_directory.map(slots::SlotLayout::Kubelet),
            store.clone(),
            bases::BaseUploads::new(bucket.clone(), store.staging().join("bases")),
        )
        .await?,
    );
    let tokens = keys::HostTokens::load(config.verifier);
    let listener = TcpListener::bind(config.bind).await?;
    tracing::info!(bind = %config.bind, "node cache is ready");
    let router = server::router(store, slots, tokens, bucket, Some(config.control_plane_url));
    axum::serve(crate::entrypoint::accept_options(listener), router)
        .with_graceful_shutdown(shutdown)
        .await
        .context("serve node cache")
}

/// The node cache inside the local runtime, which plays kubelet: each host gets a directory in
/// `slots`, deleted when the host exits, and parks its database in `directory`.
pub(crate) async fn local_router(
    directory: PathBuf,
    slots: PathBuf,
    verifier: crate::control_plane::ActorJwtVerifier,
) -> Result<axum::Router> {
    let store = Arc::new(
        store::DiskStore::open(directory.clone(), LOCAL_CAPACITY_BYTES, DEFAULT_MAX_ENTRIES)
            .await?,
    );
    let layout = Some(slots::SlotLayout::Hosts(slots));
    let uploads = bases::BaseUploads::new(None, store.staging().join("bases"));
    let slots =
        Arc::new(slots::SqliteSlots::open(directory, layout, store.clone(), uploads).await?);
    Ok(server::router(
        store,
        slots,
        keys::HostTokens::fixed(verifier),
        None,
        None,
    ))
}

/// Every assignment and resume brings the current keys, so a VM suspended across a rotation
/// keeps up.
#[derive(Clone)]
pub(crate) struct GuestSlotKeys(Arc<keys::HostTokens>);

impl GuestSlotKeys {
    /// Takes the issuer settings from the host's assignment, which the VM's boot environment lacks.
    pub(crate) fn set(
        &self,
        assignment: &std::collections::HashMap<String, String>,
        public_keys: &str,
    ) -> Result<()> {
        let config = verifier_config(&mut |name| {
            assignment
                .get(name)
                .cloned()
                .or_else(|| std::env::var(name).ok())
        })?;
        self.0
            .set(crate::control_plane::ActorJwtVerifier::for_scope(
                public_keys,
                config.issuer,
                config.audience,
                crate::control_plane::ActorTokenPurpose::ControlPlane,
                config.max_lifetime,
            )?);
        Ok(())
    }
}

pub(crate) async fn serve_guest_slot(
    root: PathBuf,
    control_plane_url: Option<String>,
) -> Result<GuestSlotKeys> {
    let directory = root.join(GUEST_CACHE);
    let store = Arc::new(
        store::DiskStore::open(directory.clone(), LOCAL_CAPACITY_BYTES, DEFAULT_MAX_ENTRIES)
            .await?,
    );
    let layout = Some(slots::SlotLayout::Guest(root.join("active")));
    let uploads = bases::BaseUploads::new(None, store.staging().join("bases"));
    let slots =
        Arc::new(slots::SqliteSlots::open(directory, layout, store.clone(), uploads).await?);
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 7103)).await?;
    let keys = keys::HostTokens::unloaded();
    let router = server::router(store, slots, keys.clone(), None, control_plane_url);
    tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(GuestSlotKeys(keys))
}

/// Restores databases on the node into a guest slot's layout, or into a plain directory. Each
/// restore stages beside its target, so the target may be its own filesystem.
pub(crate) struct ParkedRestores {
    control_plane_url: Option<String>,
}

impl ParkedRestores {
    pub(crate) fn new(control_plane_url: Option<String>) -> Self {
        Self { control_plane_url }
    }

    /// Parks `actor`'s database at `head` under `root`, the root of a slot disk, so the guest's
    /// cache reopens it without a restore.
    pub(crate) async fn park_under(
        &self,
        root: &std::path::Path,
        actor: &crate::actor::ActorKey,
        storage: SlotStorage,
        head: crate::storage::SnapshotRef,
    ) -> Result<SlotRestored> {
        let cache = root.join(GUEST_CACHE);
        let parked = cache.join(store::PARKED).join(actor_digest(actor));
        let request = SlotRestore {
            storage,
            head: head.clone(),
            head_bytes: None,
        };
        let staging = cache.join(store::STAGING);
        let (_, restored) = self.restore(&parked, staging, actor, request).await?;
        slots::record_parked(&parked, actor, head, restored.txid).await?;
        Ok(restored)
    }

    /// Writes `actor`'s database at the request's head to the returned file under `directory`.
    pub(crate) async fn restore_into(
        &self,
        directory: &std::path::Path,
        actor: &crate::actor::ActorKey,
        request: SlotRestore,
    ) -> Result<(PathBuf, SlotRestored)> {
        let staging = directory.join(store::STAGING);
        self.restore(directory, staging, actor, request).await
    }

    async fn restore(
        &self,
        directory: &std::path::Path,
        staging: PathBuf,
        actor: &crate::actor::ActorKey,
        request: SlotRestore,
    ) -> Result<(PathBuf, SlotRestored)> {
        let database = directory.join(slots::DATABASE);
        tokio::fs::create_dir_all(&database).await?;
        let restores = restores::Restores::new(None, staging, self.control_plane_url.clone());
        let slot = directory.to_string_lossy();
        let restored = restores.restore(actor, &slot, directory, request).await?;
        Ok((database.join(slots::DATABASE_FILE), restored))
    }
}

struct NodeCacheConfig {
    bind: SocketAddr,
    directory: PathBuf,
    /// Kubelet's per-pod directories, on the same filesystem as `directory`; slots are off without.
    pods_directory: Option<PathBuf>,
    capacity_bytes: u64,
    max_entries: u64,
    verifier: keys::VerifierConfig,
    /// The archive bucket parked databases are uploaded to as bases; none means no uploads.
    base_bucket: Option<String>,
    /// Where restores list Rapid log manifests, with the host's token.
    control_plane_url: String,
}

impl NodeCacheConfig {
    fn from_lookup(mut get: impl FnMut(&str) -> Option<String>) -> Result<Self> {
        let capacity_bytes = get("DURABLE_ACTORS_NODE_CACHE_CAPACITY_BYTES")
            .context("DURABLE_ACTORS_NODE_CACHE_CAPACITY_BYTES is required")?
            .parse()
            .context("DURABLE_ACTORS_NODE_CACHE_CAPACITY_BYTES must be an integer")?;
        ensure!(
            capacity_bytes > 0,
            "DURABLE_ACTORS_NODE_CACHE_CAPACITY_BYTES must be positive"
        );
        let max_entries = get("DURABLE_ACTORS_NODE_CACHE_MAX_ENTRIES")
            .map(|value| value.parse())
            .transpose()
            .context("DURABLE_ACTORS_NODE_CACHE_MAX_ENTRIES must be an integer")?
            .unwrap_or(DEFAULT_MAX_ENTRIES);
        ensure!(
            max_entries > 0,
            "DURABLE_ACTORS_NODE_CACHE_MAX_ENTRIES must be positive"
        );
        let control_plane_url = get("DURABLE_ACTORS_CONTROL_PLANE_URL")
            .context("DURABLE_ACTORS_CONTROL_PLANE_URL is required")?;
        Ok(Self {
            bind: get("DURABLE_ACTORS_NODE_CACHE_BIND")
                .unwrap_or_else(|| "0.0.0.0:7103".into())
                .parse()
                .context("DURABLE_ACTORS_NODE_CACHE_BIND must be a socket address")?,
            directory: get("DURABLE_ACTORS_NODE_CACHE_DIR")
                .unwrap_or_else(|| "/cache".into())
                .into(),
            pods_directory: get("DURABLE_ACTORS_NODE_CACHE_PODS_DIR").map(PathBuf::from),
            base_bucket: get("DURABLE_ACTORS_NODE_CACHE_BASE_BUCKET")
                .filter(|name| !name.is_empty()),
            capacity_bytes,
            max_entries,
            verifier: verifier_config(&mut get)?,
            control_plane_url,
        })
    }
}

fn verifier_config(get: &mut impl FnMut(&str) -> Option<String>) -> Result<keys::VerifierConfig> {
    Ok(keys::VerifierConfig {
        jwks_url: format!(
            "{}{}",
            get("DURABLE_ACTORS_CONTROL_PLANE_URL")
                .context("DURABLE_ACTORS_CONTROL_PLANE_URL is required")?
                .trim_end_matches('/'),
            crate::control_plane::JWKS_PATH
        ),
        issuer: get("DURABLE_ACTORS_JWT_ISSUER")
            .unwrap_or_else(|| crate::control_plane::DEFAULT_JWT_ISSUER.into()),
        audience: get("DURABLE_ACTORS_AUTHORITY_JWT_AUDIENCE")
            .unwrap_or_else(|| crate::control_plane::DEFAULT_AUTHORITY_AUDIENCE.into()),
        max_lifetime: Duration::from_secs(
            get("DURABLE_ACTORS_JWT_MAX_TTL_SECONDS")
                .map(|value| value.parse())
                .transpose()
                .context("DURABLE_ACTORS_JWT_MAX_TTL_SECONDS must be an integer")?
                .unwrap_or(crate::control_plane::DEFAULT_JWT_TTL_SECONDS),
        ),
    })
}

const GUEST_CACHE: &str = "cache";

pub(crate) async fn base_bucket(name: &str) -> Result<Arc<dyn crate::bucket::Bucket>> {
    let credentials = google_cloud_auth::credentials::Builder::default().build()?;
    Ok(Arc::new(
        crate::bucket::GcsBucket::for_restore(name, credentials).await?,
    ))
}

/// Actor state is keyed by a digest of the actor, so paths never carry customer names.
pub(crate) fn actor_digest(actor: &crate::actor::ActorKey) -> String {
    use aws_lc_rs::digest::{SHA256, digest};
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    URL_SAFE_NO_PAD.encode(digest(&SHA256, actor.storage_key().as_str().as_bytes()).as_ref())
}

fn valid_digest(digest: &str) -> bool {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    URL_SAFE_NO_PAD
        .decode(digest)
        .is_ok_and(|bytes| bytes.len() == 32)
}

#[cfg(test)]
#[path = "../tests/unit/node_cache.rs"]
mod tests;
