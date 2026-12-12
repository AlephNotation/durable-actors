use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result, ensure};

pub(super) const SLOT_IMAGE: &str = "slot.ext4";
pub(super) const SCRATCH_IMAGE: &str = "scratch.ext4";
pub(super) const SCRATCH: &str = "scratch.img";
pub(super) const SLOT: &str = "slot.img";

pub(super) struct BlankDisks {
    image: PathBuf,
    directory: PathBuf,
    target: usize,
    next: AtomicU64,
    ready: Mutex<Vec<PathBuf>>,
    refilling: AtomicBool,
}

impl BlankDisks {
    pub fn new(image: PathBuf, directory: PathBuf, target: usize) -> Arc<Self> {
        Arc::new(Self {
            image,
            directory,
            target,
            next: AtomicU64::new(0),
            ready: Mutex::default(),
            refilling: AtomicBool::new(false),
        })
    }

    pub async fn take(self: &Arc<Self>) -> Result<PathBuf> {
        let ready = self.ready.lock().unwrap().pop();
        tokio::spawn(self.clone().refill());
        match ready {
            Some(disk) => Ok(disk),
            None => self.copy().await,
        }
    }

    pub async fn refill(self: Arc<Self>) {
        if self.refilling.swap(true, Ordering::AcqRel) {
            return;
        }
        while self.ready.lock().unwrap().len() < self.target {
            match self.copy().await {
                Ok(disk) => self.ready.lock().unwrap().push(disk),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "blank disk not copied");
                    break;
                }
            }
        }
        self.refilling.store(false, Ordering::Release);
    }

    async fn copy(&self) -> Result<PathBuf> {
        tokio::fs::create_dir_all(&self.directory).await?;
        let kind = self.image.file_stem().unwrap_or_default().to_string_lossy();
        let disk = self.directory.join(format!(
            "{kind}-{}.img",
            self.next.fetch_add(1, Ordering::Relaxed)
        ));
        copy_sparse(&self.image, &disk).await?;
        Ok(disk)
    }
}

/// A database disk holds a 10 GB database beside its downloads and an export. Nothing on a scratch
/// disk outlives its VM, so it has no journal.
pub(super) async fn format_images(directory: &Path) -> Result<()> {
    format(&directory.join(SLOT_IMAGE), SLOT_BYTES, &SLOT_OPTIONS).await?;
    let scratch = "root_owner=10001:10001,lazy_itable_init=0";
    let options = ["-L", "scratch", "-O", "^has_journal", "-E", scratch];
    format(&directory.join(SCRATCH_IMAGE), 10 << 30, &options).await
}

/// A slot disk that starts with the files under `root`.
pub(super) async fn format_slot_from(image: &Path, root: &Path) -> Result<()> {
    let root = root.to_str().context("slot root is not UTF-8")?;
    let options: Vec<&str> = SLOT_OPTIONS.into_iter().chain(["-d", root]).collect();
    format(image, SLOT_BYTES, &options).await
}

const SLOT_BYTES: u64 = 24 << 30;
const SLOT_OPTIONS: [&str; 4] = ["-L", "slot", "-E", "lazy_itable_init=0,lazy_journal_init=1"];

async fn format(image: &Path, bytes: u64, options: &[&str]) -> Result<()> {
    tokio::fs::File::create(image).await?.set_len(bytes).await?;
    let status = tokio::process::Command::new("mke2fs")
        .args(["-q", "-t", "ext4", "-F", "-m", "0"])
        .args(options)
        .arg(image)
        .status()
        .await
        .context("run mke2fs")?;
    ensure!(status.success(), "mke2fs on {} failed", image.display());
    Ok(())
}

/// The disk image is mostly holes; a plain copy would write them all out.
pub(super) async fn copy_sparse(from: &Path, to: &Path) -> Result<()> {
    let status = tokio::process::Command::new("cp")
        .arg("--sparse=always")
        .arg(from)
        .arg(to)
        .status()
        .await
        .context("copy a disk image")?;
    ensure!(status.success(), "copy of {} failed", from.display());
    Ok(())
}

/// A full snapshot writes every page; runs of zeros become holes, in place.
pub(super) async fn dig_holes(path: &Path) -> Result<()> {
    let status = tokio::process::Command::new("fallocate")
        .arg("--dig-holes")
        .arg(path)
        .status()
        .await
        .context("dig holes in a snapshot")?;
    ensure!(status.success(), "fallocate on {} failed", path.display());
    Ok(())
}
