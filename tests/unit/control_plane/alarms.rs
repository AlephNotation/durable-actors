use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

fn actor() -> ActorKey {
    ActorKey {
        project_id: "project".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    }
}

fn claimed(actor: ActorKey, revision: u64) -> ClaimedAlarm {
    ClaimedAlarm {
        actor,
        revision,
        retry_count: 0,
    }
}

async fn with_each_store(test: impl AsyncFn(&dyn AlarmStore) -> Result<()>) -> Result<()> {
    test(&MemoryAlarmStore::default()).await?;
    test(&SqliteAlarmStore::open(":memory:".into()).await?).await?;
    crate::postgres::testing::with_postgres(async |database| {
        test(&PostgresAlarmStore::new(PostgresDatabase::lazy(
            &database.url,
        )?))
        .await
    })
    .await
}

#[tokio::test]
async fn due_alarms_are_claimed_once_while_queued() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(100)).await?;

        assert!(store.claim_due(99, 0, 100).await?.is_empty());
        assert_eq!(
            store.claim_due(100, 0, 100).await?,
            vec![claimed(actor(), 1)]
        );
        assert!(store.claim_due(200, 99, 100).await?.is_empty());
        assert_eq!(store.get(&actor()).await?, Some(100));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn queued_alarms_are_reclaimed_after_their_window_expires() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(100)).await?;
        store.claim_due(100, 0, 100).await?;

        assert_eq!(
            store.claim_due(400, 100, 100).await?,
            vec![claimed(actor(), 1)]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn refreshed_claims_expire_only_after_refreshes_stop() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(100)).await?;
        let alarm = store.claim_due(100, 0, 100).await?.remove(0);

        assert!(store.refresh(&alarm, 100, 200).await?);

        assert!(store.claim_due(300, 199, 100).await?.is_empty());
        assert_eq!(store.claim_due(300, 200, 100).await?, vec![alarm]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn stale_refreshes_leave_reclaimed_and_replaced_alarms_alone() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(100)).await?;
        let stale = store.claim_due(100, 0, 100).await?.remove(0);
        let reclaimed = store.claim_due(400, 100, 100).await?.remove(0);

        assert!(!store.refresh(&stale, 100, 450).await?);
        assert_eq!(store.claim_due(500, 400, 100).await?, vec![reclaimed]);

        store.update(&actor(), Some(600)).await?;
        assert!(!store.refresh(&stale, 500, 650).await?);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn latest_update_replaces_or_deletes_an_alarm() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(200)).await?;
        store.update(&actor(), Some(100)).await?;
        assert_eq!(store.get(&actor()).await?, Some(100));

        store.update(&actor(), None).await?;
        assert_eq!(store.get(&actor()).await?, None);
        assert!(store.claim_due(200, 0, 100).await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn finishing_a_claim_clears_the_alarm() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(100)).await?;
        let alarm = store.claim_due(100, 0, 100).await?.remove(0);

        store.finish(&alarm).await?;

        assert_eq!(store.get(&actor()).await?, None);
        assert!(store.claim_due(1_000, 1_000, 100).await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_alarm_replaced_during_delivery_survives_finish_and_is_claimable() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(100)).await?;
        let alarm = store.claim_due(100, 0, 100).await?.remove(0);

        store.update(&actor(), Some(150)).await?;
        store.finish(&alarm).await?;

        assert_eq!(store.get(&actor()).await?, Some(150));
        assert_eq!(
            store.claim_due(150, 0, 100).await?,
            vec![claimed(actor(), 2)]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn sqlite_alarms_survive_a_restart_and_release_interrupted_claims() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("alarms.sqlite3");
    let store = SqliteAlarmStore::open(path.clone()).await?;
    store.update(&actor(), Some(100)).await?;
    store.claim_due(100, 0, 100).await?;
    drop(store);

    let store = SqliteAlarmStore::open(path).await?;

    assert_eq!(store.get(&actor()).await?, Some(100));
    assert_eq!(
        store.claim_due(100, 0, 100).await?,
        vec![claimed(actor(), 1)]
    );
    Ok(())
}

#[tokio::test]
async fn retries_reschedule_the_same_revision_and_count_attempts() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(100)).await?;
        let alarm = store.claim_due(100, 0, 100).await?.remove(0);

        store.retry(&alarm, 300).await?;

        assert_eq!(store.get(&actor()).await?, Some(300));
        assert!(store.claim_due(299, 0, 100).await?.is_empty());
        let retried = store.claim_due(300, 0, 100).await?.remove(0);
        assert_eq!((retried.revision, retried.retry_count), (1, 1));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_new_alarm_resets_retries_and_is_not_rescheduled_by_the_old_one() -> Result<()> {
    with_each_store(async |store| {
        store.update(&actor(), Some(100)).await?;
        let alarm = store.claim_due(100, 0, 100).await?.remove(0);
        store.retry(&alarm, 300).await?;
        let retried = store.claim_due(300, 0, 100).await?.remove(0);

        store.update(&actor(), Some(500)).await?;
        store.retry(&retried, 400).await?;

        assert_eq!(store.get(&actor()).await?, Some(500));
        assert_eq!(
            store.claim_due(500, 0, 100).await?,
            vec![claimed(actor(), 2)]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn sqlite_alarms_written_before_retries_gain_a_retry_count() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("alarms.sqlite3");
    Connection::open(&path)?.execute_batch(
        "CREATE TABLE alarms (
            project_id TEXT NOT NULL, actor_name TEXT NOT NULL, actor_id TEXT NOT NULL,
            revision INTEGER NOT NULL, timestamp_ms INTEGER, queued_at_ms INTEGER,
            PRIMARY KEY (project_id, actor_name, actor_id)
        );
        INSERT INTO alarms VALUES ('project', 'Counter', 'one', 4, 100, NULL);",
    )?;

    let store = SqliteAlarmStore::open(path).await?;

    assert_eq!(
        store.claim_due(100, 0, 100).await?,
        vec![claimed(actor(), 4)]
    );
    Ok(())
}

#[tokio::test]
async fn a_successful_delivery_clears_the_alarm() -> Result<()> {
    let store = MemoryAlarmStore::default();
    let alarm = due_alarm(&store).await?;

    deliver(&store, &FailingDelivery::new(0), &alarm).await;

    assert_eq!(store.get(&actor()).await?, None);
    Ok(())
}

#[tokio::test]
async fn a_failed_delivery_is_retried_later_with_backoff() -> Result<()> {
    let store = MemoryAlarmStore::default();
    let alarm = due_alarm(&store).await?;
    let delivery = FailingDelivery::new(usize::MAX);
    let before = now_ms()?;

    deliver(&store, &delivery, &alarm).await;
    let first = store.get(&actor()).await?.unwrap();
    let retried = store.claim_due(first, 0, 1).await?.remove(0);
    deliver(&store, &delivery, &retried).await;
    let second = store.get(&actor()).await?.unwrap();

    assert_eq!(delivery.attempts(), 2);
    assert!((before + 2_000..=now_ms()? + 2_000).contains(&first));
    assert!(second >= before + 4_000);
    Ok(())
}

#[tokio::test]
async fn delivery_gives_up_and_clears_the_alarm_after_the_last_retry() -> Result<()> {
    let store = MemoryAlarmStore::default();
    let mut alarm = due_alarm(&store).await?;
    for _ in 0..MAX_RETRIES {
        store.retry(&alarm, 100).await?;
        alarm = store.claim_due(100, 0, 1).await?.remove(0);
    }

    deliver(&store, &FailingDelivery::new(usize::MAX), &alarm).await;

    assert_eq!(alarm.retry_count, MAX_RETRIES);
    assert_eq!(store.get(&actor()).await?, None);
    Ok(())
}

#[tokio::test]
async fn suspended_deliveries_preserve_the_alarm_without_retries() -> Result<()> {
    struct SuspendedDelivery(AtomicUsize);
    #[async_trait]
    impl AlarmDelivery for SuspendedDelivery {
        async fn attempt(&self, _: &ClaimedAlarm) -> Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(crate::control_plane::access::AccessDisabled.into())
        }
    }
    let store = MemoryAlarmStore::default();
    let alarm = due_alarm(&store).await?;
    let delivery = SuspendedDelivery(AtomicUsize::new(0));
    deliver(&store, &delivery, &alarm).await;
    assert_eq!(delivery.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.get(&actor()).await?, Some(100));
    assert_eq!(store.claim_due(400, 100, 1).await?, vec![alarm]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_running_delivery_keeps_its_claim_fresh() -> Result<()> {
    struct ProbingDelivery(Arc<MemoryAlarmStore>);
    #[async_trait]
    impl AlarmDelivery for ProbingDelivery {
        async fn attempt(&self, _: &ClaimedAlarm) -> Result<()> {
            tokio::time::sleep(CLAIM_REFRESH_INTERVAL + Duration::from_secs(1)).await;
            anyhow::ensure!(self.0.claim_due(now_ms()?, 100, 1).await?.is_empty());
            Ok(())
        }
    }
    let store = Arc::new(MemoryAlarmStore::default());
    let alarm = due_alarm(&store).await?;

    deliver_claimed(&*store, &ProbingDelivery(store.clone()), &alarm, 100).await;

    assert_eq!(store.get(&actor()).await?, None);
    Ok(())
}

async fn due_alarm(store: &MemoryAlarmStore) -> Result<ClaimedAlarm> {
    store.update(&actor(), Some(100)).await?;
    Ok(store.claim_due(100, 0, 1).await?.remove(0))
}

struct FailingDelivery {
    failures: usize,
    attempts: AtomicUsize,
}

impl FailingDelivery {
    fn new(failures: usize) -> Self {
        Self {
            failures,
            attempts: AtomicUsize::new(0),
        }
    }

    fn attempts(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl AlarmDelivery for FailingDelivery {
    async fn attempt(&self, _alarm: &ClaimedAlarm) -> Result<()> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
        anyhow::ensure!(attempt >= self.failures, "actor host is unavailable");
        Ok(())
    }
}
