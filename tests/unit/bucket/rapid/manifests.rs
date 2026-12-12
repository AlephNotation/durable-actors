use super::*;
use crate::postgres::{PostgresDatabase, testing::with_postgres};
use manifests::{MovingManifests, PostgresManifests};

#[tokio::test]
async fn postgres_manifests_find_acknowledged_writes_without_archive_objects() -> Result<()> {
    with_postgres(async |database| {
        let f = Fixture::new()?;
        let manifests: Arc<dyn ManifestStore> = Arc::new(PostgresManifests::new(
            PostgresDatabase::connect(&database.url).await?,
            f.archive.clone(),
        ));
        let store = store_with(&f, manifests.clone())?;
        store.start(&f.stream, None).await?;
        for version in 1..=3 {
            store
                .put(&f.stream.object(version), state(version, 1)?)
                .await?;
        }
        assert!(super::manifests(&f).await.is_empty());
        assert_eq!(
            store_with(&f, manifests)?.latest(&f.stream.prefix).await?,
            Some((f.stream.object(3), state(3, 1)?))
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn postgres_manifests_keep_the_first_manifest_of_a_segment() -> Result<()> {
    with_postgres(async |database| {
        let f = Fixture::new()?;
        let store = f.store()?;
        store.start(&f.stream, None).await?;
        store.put(&f.stream.object(1), state(1, 1)?).await?;
        let manifest = super::manifests(&f).await.pop().unwrap();
        let postgres = PostgresManifests::new(
            PostgresDatabase::connect(&database.url).await?,
            f.archive.clone(),
        );
        assert!(postgres.publish(&manifest).await?);
        assert!(postgres.publish(&manifest).await?);
        let mut other = manifest.clone();
        other.first_version += 1;
        assert!(!postgres.publish(&other).await?);
        let listed = postgres.list(&actor(&f)?, &[2, 1]).await?;
        assert!(listed[0].manifests.is_empty());
        assert_eq!(listed[1].manifests.len(), 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn postgres_manifests_list_segments_for_the_history_sweep() -> Result<()> {
    with_postgres(async |database| {
        let f = Fixture::new()?;
        let store = f.store()?;
        store.start(&f.stream, None).await?;
        store.put(&f.stream.object(1), state(1, 1)?).await?;
        let manifest = super::manifests(&f).await.pop().unwrap();
        let postgres = PostgresManifests::new(
            PostgresDatabase::connect(&database.url).await?,
            f.archive.clone(),
        );
        assert!(postgres.publish(&manifest).await?);
        let key = manifest.key()?;
        let actor = key.split_once('~').unwrap().0;
        let swept = postgres.swept(actor).await?;
        assert_eq!(swept.len(), 1);
        assert_eq!(swept[0].0, key);
        assert_eq!(
            postgres
                .get(&manifest.id)
                .await?
                .map(|kept| kept.first_version),
            Some(manifest.first_version)
        );
        postgres.forget(&manifest.id).await?;
        assert!(postgres.swept(actor).await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn backfill_copies_archive_manifests_and_lists_legacy_epochs_from_the_archive() -> Result<()>
{
    with_postgres(async |database| {
        let f = Fixture::new()?;
        let second = second_epoch(&f);
        for (stream, version) in [(&f.stream, 1), (&second, 2)] {
            let store = f.store()?;
            store.start(stream, None).await?;
            store
                .put(&stream.object(version), state(version, stream.owner_epoch)?)
                .await?;
        }
        let marker = format!("{}log~legacy.replicated", object_name(&second.prefix)?);
        f.archive
            .compare_and_swap(&marker, None, Payload::from(b"{}".to_vec()))
            .await?;
        let database = PostgresDatabase::connect(&database.url).await?;
        let moving = MovingManifests::new(
            PostgresManifests::new(database.clone(), f.archive.clone()),
            f.archive.clone(),
        );
        assert_eq!(moving.backfill().await?, 0);
        assert_eq!(moving.backfill().await?, 0);
        let listed = PostgresManifests::new(database, f.archive.clone())
            .list(&actor(&f)?, &[1, 2])
            .await?;
        assert_eq!(listed[0].manifests.len(), 1);
        assert!(listed[0].keys.is_empty());
        assert_eq!(listed[1].manifests.len(), 1);
        assert!(listed[1].keys.contains(&marker));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn moving_manifests_publish_to_both_stores_and_read_either() -> Result<()> {
    with_postgres(async |database| {
        let f = Fixture::new()?;
        let old = f.store()?;
        old.start(&f.stream, None).await?;
        old.put(&f.stream.object(1), state(1, 1)?).await?;
        let moving: Arc<dyn ManifestStore> = Arc::new(MovingManifests::new(
            PostgresManifests::new(
                PostgresDatabase::connect(&database.url).await?,
                f.archive.clone(),
            ),
            f.archive.clone(),
        ));
        let second = second_epoch(&f);
        let new = store_with(&f, moving.clone())?;
        new.start(&second, None).await?;
        new.put(&second.object(2), state(2, 2)?).await?;
        assert_eq!(super::manifests(&f).await.len(), 2);
        let reader = store_with(&f, moving)?;
        assert_eq!(
            reader.latest(&f.stream.prefix).await?,
            Some((f.stream.object(1), state(1, 1)?))
        );
        assert_eq!(
            reader.latest(&second.prefix).await?,
            Some((second.object(2), state(2, 2)?))
        );
        Ok(())
    })
    .await
}

#[test]
fn a_restore_skips_segments_that_end_at_or_below_its_floor() -> Result<()> {
    let f = Fixture::new()?;
    let segment = |id: &str, first_version| Manifest {
        format: 1,
        id: id.into(),
        stream: f.stream.clone(),
        first_version,
        replicas: Vec::new(),
    };
    let listing = manifests::EpochListing {
        keys: Default::default(),
        manifests: vec![segment("a", 1), segment("b", 101), segment("c", 201)],
    };
    let key = |id| segment(id, 0).key().unwrap();

    assert!(listing.segments_through(99).is_empty());
    assert_eq!(listing.segments_through(100), [key("a")].into());
    assert_eq!(
        listing.segments_through(10_000),
        [key("a"), key("b")].into()
    );
    Ok(())
}

fn store_with(f: &Fixture, manifests: Arc<dyn ManifestStore>) -> Result<RapidSnapshots> {
    RapidSnapshots::new(
        f.archive.clone(),
        Arc::new(BucketSnapshots(f.archive.clone())),
        manifests,
        f.zones
            .iter()
            .map(|zone| zone.clone() as Arc<dyn LogZone>)
            .collect(),
        f.placement,
        crate::bucket::ArchiveBatchConfig::default(),
        CancellationToken::new(),
    )
}

fn actor(f: &Fixture) -> Result<ActorKey> {
    crate::storage_paths::actor_from_snapshot(&f.stream.object(1))
}

fn second_epoch(f: &Fixture) -> StateStream {
    StateStream {
        session: "second".into(),
        prefix: f
            .stream
            .prefix
            .replace(&format!("{:032x}/", 1), &format!("{:032x}/", 2)),
        owner_epoch: 2,
        base_version: 1,
    }
}
