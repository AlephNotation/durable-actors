use super::*;
use futures_util::{StreamExt, TryStreamExt, stream};
use std::collections::BTreeSet;

impl LogStorage {
    pub async fn latest(&self, prefix: &str, fence: bool) -> Result<Option<(String, Payload)>> {
        let (checkpoint, records) =
            tokio::try_join!(self.snapshots.latest(prefix), self.records(prefix, fence))?;
        let mut records = records;
        if let Some((key, bytes)) = checkpoint {
            insert(&mut records, key, bytes)?;
        }
        Ok(records
            .into_iter()
            .max_by_key(|(key, _)| super::super::snapshots::version(key)))
    }

    pub async fn records(&self, prefix: &str, fence: bool) -> Result<BTreeMap<String, Payload>> {
        let started = std::time::Instant::now();
        let listing = self.epoch_listing(prefix).await?;
        let mut records = BTreeMap::new();
        let manifests = self
            .read_segments(
                &[(prefix.to_owned(), &listing)],
                fence,
                &|_, _| false,
                &mut |object, state| insert(&mut records, object, state),
            )
            .await?;
        tracing::info!(
            event = "rapid_history_scanned",
            prefix,
            manifests,
            records = records.len(),
            duration_ms = started.elapsed().as_secs_f64() * 1000.0
        );
        Ok(records)
    }

    /// The log segments under the epoch `prefix`.
    pub async fn epoch_listing(&self, prefix: &str) -> Result<EpochListing> {
        let (actor, epoch) = manifests::parse_epoch_prefix(prefix)?;
        self.manifests
            .list(&actor, &[epoch])
            .await?
            .pop()
            .context("missing epoch listing")
    }

    /// The listings of one actor's epoch `prefixes`, in one request. A failed listing leaves those
    /// epochs to be read on demand.
    pub async fn epoch_listings(&self, prefixes: &[String]) -> Vec<Arc<EpochListing>> {
        let listed = async {
            let mut actor = None;
            let mut epochs = Vec::new();
            for prefix in prefixes {
                let (owner, epoch) = manifests::parse_epoch_prefix(prefix)?;
                ensure!(
                    actor.get_or_insert_with(|| owner.clone()) == &owner,
                    "epochs of different actors"
                );
                epochs.push(epoch);
            }
            match actor {
                Some(actor) => self.manifests.list(&actor, &epochs).await,
                None => Ok(Vec::new()),
            }
        };
        match listed.await {
            Ok(listings) => listings.into_iter().map(Arc::new).collect(),
            Err(error) => {
                tracing::warn!(event = "rapid_epoch_listing_failed", %error);
                prefixes.iter().map(|_| Arc::default()).collect()
            }
        }
    }

    /// Reads, at once, the log segments of the given epochs, and keeps their records above
    /// `first` through `head`, so a restore walks that history in memory.
    pub async fn prefetch_segments(
        &self,
        epochs: &[(String, Arc<EpochListing>)],
        first: u64,
        head: u64,
    ) -> index::Prefetched {
        let started = std::time::Instant::now();
        let epochs: Vec<_> = epochs
            .iter()
            .map(|(prefix, listed)| (format!("{prefix}/"), listed.as_ref()))
            .collect();
        let mut records = BTreeMap::new();
        // Live segments read as bounded ranges, and archived ones through their indexes.
        let live = self.live_manifests();
        let below: BTreeSet<String> = epochs
            .iter()
            .flat_map(|(_, listing)| listing.segments_through(first))
            .collect();
        let skip = |listing: &EpochListing, key: &str| {
            live.contains(key) || below.contains(key) || archived(&listing.keys, key)
        };
        let read = self
            .read_segments(&epochs, false, &skip, &mut |object, state| {
                if super::super::snapshots::version(&object)
                    .is_some_and(|version| version > first && version <= head)
                {
                    records.insert(object, state);
                }
                Ok(())
            })
            .await;
        let segments = match read {
            Ok(segments) => segments,
            Err(error) => {
                tracing::warn!(event = "rapid_segment_prefetch_failed", error = %format!("{error:#}"));
                return index::Prefetched::default();
            }
        };
        tracing::info!(
            event = "rapid_segment_prefetch",
            epochs = epochs.len(),
            segments,
            records = records.len(),
            duration_ms = started.elapsed().as_secs_f64() * 1000.0
        );
        index::Prefetched {
            records,
            batches: segments,
        }
    }

    /// Reads every segment `epochs` list that `skip` passes over, `PREFETCH_BATCHES` at a time,
    /// and passes each checked record to `keep`. Returns how many segments it read.
    async fn read_segments(
        &self,
        epochs: &[(String, &EpochListing)],
        fence: bool,
        skip: &(dyn Fn(&EpochListing, &str) -> bool + Sync),
        keep: &mut (dyn FnMut(String, Payload) -> Result<()> + Send),
    ) -> Result<usize> {
        let mut manifests = Vec::new();
        for (epoch, (_, listing)) in epochs.iter().enumerate() {
            for (key, manifest) in listing.segments()? {
                if !skip(listing, &key) {
                    manifests.push((epoch, key, manifest));
                }
            }
        }
        let count = manifests.len();
        let mut segments = stream::iter(manifests)
            .map(|(epoch, key, manifest)| async move {
                let (prefix, listing) = &epochs[epoch];
                let manifest = self.manifest(&key, manifest, prefix).await?;
                let records = self
                    .read_segment(&manifest, fence, Some(&listing.keys))
                    .await?;
                anyhow::Ok((manifest, records))
            })
            .buffer_unordered(PREFETCH_BATCHES);
        while let Some((manifest, segment)) = segments.try_next().await? {
            for record in segment {
                let object = manifest.stream.object(record.version);
                let reference = manifest.stream.snapshot(&record.state)?;
                ensure!(
                    reference.object == object && record.version >= manifest.first_version,
                    "log record identity mismatch"
                );
                keep(object, record.state)?;
            }
        }
        Ok(count)
    }

    /// The manifest at `key`, read from the archive unless a listing returned it, checked to
    /// belong to the epoch `prefix`.
    pub async fn manifest(
        &self,
        key: &str,
        listed: Option<Manifest>,
        prefix: &str,
    ) -> Result<Manifest> {
        let manifest = match listed {
            Some(manifest) => manifest,
            None => {
                let stored = self
                    .archive
                    .get(key)
                    .await?
                    .context("log manifest disappeared")?;
                serde_json::from_reader(stored.bytes.reader())?
            }
        };
        manifest.validate(key, prefix, &self.zones)?;
        Ok(manifest)
    }

    /// A segment's records from its Rapid replicas, merged with any archived copy. `listed`, the
    /// keys around it, spares the archive lookups when it shows the segment was never archived.
    async fn read_segment(
        &self,
        manifest: &Manifest,
        fence: bool,
        listed: Option<&BTreeSet<String>>,
    ) -> Result<Vec<Record>> {
        if let Some(listed) = listed
            && !archived(listed, &manifest.key()?)
        {
            return self.read_replicas(manifest, fence).await;
        }
        let marker = self.archive.get(&manifest.marker("replicated")?).await?;
        let (end, archived) = self.archived(manifest).await?;
        if let Some(marker) = marker {
            let closed: archive::ClosedSegment = serde_json::from_reader(marker.bytes.reader())?;
            closed.validate(manifest, end, &archived)?;
            return Ok(archived);
        }
        let rapid = match self.read_replicas(manifest, fence).await {
            Ok(records) => records,
            Err(error) => {
                if let Some(marker) = self.archive.get(&manifest.marker("replicated")?).await? {
                    let closed: archive::ClosedSegment =
                        serde_json::from_reader(marker.bytes.reader())?;
                    let (end, records) = self.archived(manifest).await?;
                    closed.validate(manifest, end, &records)?;
                    return Ok(records);
                }
                return Err(error);
            }
        };
        let mut merged = BTreeMap::new();
        for record in archived.into_iter().chain(rapid) {
            ensure!(
                merged
                    .get(&record.version)
                    .is_none_or(|prior| prior == &record),
                "conflicting archived record"
            );
            merged.insert(record.version, record);
        }
        Ok(merged.into_values().collect())
    }

    pub async fn archived(&self, manifest: &Manifest) -> Result<(u64, Vec<Record>)> {
        let started = std::time::Instant::now();
        let mut batches = 0;
        let mut downloaded_bytes = 0;
        let prefix = format!("{}~", manifest.key()?.trim_end_matches(".manifest"));
        let mut offsets = BTreeMap::new();
        for key in self.archive.list(&prefix).await? {
            let range = key
                .strip_prefix(&prefix)
                .and_then(|v| v.strip_suffix(".batch"))
                .context("invalid archive batch key")?;
            let (start, end) = range
                .split_once('~')
                .context("invalid archive batch range")?;
            let (mut offset, end) = (start.parse::<u64>()?, end.parse::<u64>()?);
            ensure!(end > offset, "invalid archive batch boundary");
            let bytes = self
                .archive
                .get(&key)
                .await?
                .context("archive batch missing")?
                .bytes;
            batches += 1;
            downloaded_bytes += bytes.len();
            ensure!(
                bytes.len() as u64 == end - offset,
                "archive batch length mismatch"
            );
            for record in frame::decode(&bytes)? {
                let reference = manifest.stream.snapshot(&record.state)?;
                ensure!(
                    reference.object == manifest.stream.object(record.version)
                        && record.version >= manifest.first_version,
                    "archive record identity mismatch"
                );
                let next = offset + (frame::HEADER + record.state.len()) as u64;
                ensure!(
                    offsets.get(&offset).is_none_or(|prior| prior == &record),
                    "conflicting archive overlap"
                );
                offsets.insert(offset, record);
                offset = next;
            }
            ensure!(offset == end, "incomplete archive batch");
        }
        let mut through = 0;
        let mut records: Vec<Record> = Vec::new();
        for (offset, record) in offsets {
            ensure!(offset == through, "gap in archived segment");
            ensure!(
                records
                    .last()
                    .is_none_or(|r| r.version.checked_add(1) == Some(record.version)),
                "nonconsecutive archived versions"
            );
            through += (frame::HEADER + record.state.len()) as u64;
            records.push(record);
        }
        tracing::info!(event = "rapid_archive_read", segment = %manifest.id, batches, downloaded_bytes,
            records = records.len(), duration_ms = started.elapsed().as_secs_f64() * 1000.0);
        Ok((through, records))
    }

    /// Fences a segment whose owner never sealed it, so its writer can append nothing more, and
    /// checks that it reads.
    pub async fn recover_segment(&self, manifest: &Manifest) -> Result<()> {
        self.read_segment(manifest, true, None).await?;
        Ok(())
    }

    /// Archives a segment as hosts did before bases, so tests can build legacy history.
    #[cfg(test)]
    pub async fn archive_segment(&self, manifest: &Manifest) -> Result<()> {
        let records = self.read_segment(manifest, true, None).await?;
        if self
            .archive
            .get(&manifest.marker("replicated")?)
            .await?
            .is_some()
        {
            return Ok(());
        }
        let (mut through, _) = self.archived(manifest).await?;
        let end_offset = records
            .iter()
            .map(|r| (frame::HEADER + r.state.len()) as u64)
            .sum();
        let mut closed = archive::ClosedSegment {
            last_version: records
                .last()
                .map_or(manifest.first_version - 1, |r| r.version),
            end_offset,
        };
        if let Some(marker) = self.archive.get(&manifest.marker("closed")?).await? {
            closed = serde_json::from_reader(marker.bytes.reader())?;
            closed.validate(manifest, end_offset, &records)?;
        }
        let mut offset = 0;
        let mut batch = crate::payload::Spool::new();
        let mut length = 0;
        for record in records {
            let size = frame::HEADER + record.state.len();
            offset += size as u64;
            if offset <= through {
                continue;
            }
            record.write_to(&mut batch)?;
            length += size;
            if length >= self.batch.bytes {
                let bytes = std::mem::replace(&mut batch, crate::payload::Spool::new()).finish()?;
                self.put_batch(manifest, through, bytes).await?;
                through += length as u64;
                length = 0;
            }
        }
        if length > 0 {
            self.put_batch(manifest, through, batch.finish()?).await?;
        }
        self.mark_replicated(manifest, &closed).await
    }

    pub(super) async fn read_replicas(
        &self,
        manifest: &Manifest,
        fence: bool,
    ) -> Result<Vec<Record>> {
        let reads = futures_util::future::join_all(
            manifest
                .replicas
                .iter()
                .map(|replica| async move { self.zone(replica)?.read(replica, fence).await }),
        )
        .await;
        let mut copies = Vec::new();
        for read in reads {
            match read {
                Ok(bytes) => copies.push(frame::decode(&bytes)?),
                Err(error) if out_of_space(&error) => {
                    return Err(error.context("no space left to stage the log segment"));
                }
                Err(error) => tracing::warn!(%error, "Rapid log replica unavailable during read"),
            }
        }
        ensure!(
            !copies.is_empty(),
            "acknowledged log is unavailable in all configured zones"
        );
        let mut selected = Vec::new();
        for records in copies {
            for (left, right) in selected.iter().zip(&records) {
                ensure!(left == right, "divergent log replicas");
            }
            if records.len() > selected.len() {
                selected = records;
            }
        }
        // A complete uncertain tail is made durable in Standard before ownership advances.
        Ok(selected)
    }
}

/// Whether a read failed for lack of room on this machine, which no other replica would have.
pub(super) fn out_of_space(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::StorageFull)
    })
}

fn insert(records: &mut BTreeMap<String, Payload>, key: String, bytes: Payload) -> Result<()> {
    ensure!(
        records.get(&key).is_none_or(|prior| prior == &bytes),
        "conflicting state records"
    );
    records.insert(key, bytes);
    Ok(())
}

/// Whether the archive holds any of the segment `manifest` names: its marker or a batch.
fn archived(listed: &BTreeSet<String>, manifest: &str) -> bool {
    let Some(stem) = manifest.strip_suffix(".manifest") else {
        return true;
    };
    let batches = format!("{stem}~");
    listed.contains(&format!("{stem}.replicated"))
        || listed
            .range(batches.clone()..)
            .next()
            .is_some_and(|key| key.starts_with(&batches))
}
