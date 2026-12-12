use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Result, ensure};
use ext4_view::Ext4;
use tokio::sync::{OwnedMutexGuard, Semaphore};
use tokio_util::task::TaskTracker;

use crate::{
    actor::ActorKey,
    bucket::Bucket,
    node_cache::{base_bucket, due_base, upload_base},
    storage::SnapshotRef,
};

/// Above the 10 GB database cap.
const MAX_BASE_BYTES: u64 = 12 << 30;
const MAX_RECORD_BYTES: u64 = 64 << 10;
const CONCURRENT_UPLOADS: usize = 4;

#[derive(Clone)]
pub(super) struct ParkedBases {
    bucket: Option<Arc<dyn Bucket>>,
    permits: Arc<Semaphore>,
    staging: PathBuf,
}

impl ParkedBases {
    pub async fn connect(bucket: Option<&str>, staging: PathBuf) -> Result<Self> {
        let bucket = match bucket {
            Some(name) => Some(base_bucket(name).await?),
            None => None,
        };
        Ok(Self {
            bucket,
            permits: Arc::new(Semaphore::new(CONCURRENT_UPLOADS)),
            staging,
        })
    }

    pub fn upload(
        &self,
        tasks: &TaskTracker,
        actor: ActorKey,
        disk: PathBuf,
        held: OwnedMutexGuard<()>,
    ) {
        let Some(bucket) = self.bucket.clone() else {
            return;
        };
        // Bounds staged copies; a skipped base stays due.
        let Ok(permit) = self.permits.clone().try_acquire_owned() else {
            tracing::info!(event = "sqlite_base_skipped", "every base upload is in use");
            return;
        };
        let staging = self.staging.clone();
        tasks.spawn(async move {
            // Runs under the actor's lock: the next VM writes this disk.
            let copied =
                tokio::task::spawn_blocking(move || copy_out(&actor, &disk, &staging)).await;
            drop(held);
            match copied.map_err(anyhow::Error::from).and_then(|copied| copied) {
                Ok(Some((copy, snapshot, txid))) => {
                    upload_base(bucket.as_ref(), &copy, &snapshot, txid).await
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(event = "sqlite_base_upload_failed", error = %format!("{error:#}"));
                }
            }
            drop(permit);
        });
    }
}

impl ParkedBases {
    /// Uploads `file`, a database the node restored at `snapshot`, as the actor's base.
    pub async fn upload_restored(&self, file: &Path, snapshot: &SnapshotRef, txid: u64) {
        if let Some(bucket) = &self.bucket {
            upload_base(bucket.as_ref(), file, snapshot, txid).await;
        }
    }
}

fn copy_out(
    actor: &ActorKey,
    disk: &Path,
    staging: &Path,
) -> Result<Option<(tempfile::TempPath, SnapshotRef, u64)>> {
    let disk = Ext4::load_from_path(disk)?;
    let Some((database, snapshot, txid)) = due_base(actor, |path| read_record(&disk, path))? else {
        return Ok(None);
    };
    let mut source = disk.open(database.as_str())?;
    ensure!(
        source.metadata().len() <= MAX_BASE_BYTES,
        "the parked database is larger than any database"
    );
    std::fs::create_dir_all(staging)?;
    let mut copy = tempfile::NamedTempFile::new_in(staging)?;
    let mut writer = std::io::BufWriter::with_capacity(1 << 20, copy.as_file_mut());
    std::io::copy(&mut source, &mut writer)?;
    writer.flush()?;
    drop(writer);
    Ok(Some((copy.into_temp_path(), snapshot, txid)))
}

fn read_record(disk: &Ext4, path: &str) -> Result<Option<Vec<u8>>> {
    if !disk.exists(path)? {
        return Ok(None);
    }
    ensure!(
        disk.metadata(path)?.len() <= MAX_RECORD_BYTES,
        "the parked record is too large"
    );
    Ok(Some(disk.read(path)?))
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../../../../tests/unit/sandbox/firecracker/bases.rs"]
mod tests;
