use super::*;
use crate::redis_client::RedisConfig;
use std::sync::Mutex;

#[tokio::test]
async fn one_reaper_ends_a_dead_gateways_sockets_and_leaves_live_ones() -> Result<()> {
    let Ok(url) = std::env::var("DURABLE_ACTORS_TEST_REDIS_URL") else {
        return Ok(());
    };
    let namespace = format!("test:{}", uuid::Uuid::new_v4());
    let redis = Redis::connect(&RedisConfig { url, ca_cert: None })?;
    let dead = HeldSockets::new(redis.clone(), &namespace);
    let live = HeldSockets::new(redis.clone(), &namespace);
    dead.beat().await?;
    live.beat().await?;
    let room = ActorKey {
        project_id: "test".into(),
        actor_name: "Room".into(),
        actor_id: "one".into(),
    };
    dead.hold(&room, &connection("a", &[])).await?;
    dead.hold(&room, &connection("b", &[])).await?;
    dead.hold(&room, &connection("b", &["red"])).await?;
    live.hold(&room, &connection("c", &[])).await?;
    redis
        .run::<()>(command("DEL", dead.keys.alive(&dead.gateway)))
        .await?;

    let delivered = Arc::new(Delivered::default());
    let first = reaper(&redis, &namespace, &delivered);
    let second = reaper(&redis, &namespace, &delivered);
    tokio::try_join!(first.reap(), second.reap())?;
    first.reap().await?;

    let mut ended = delivered.0.lock().unwrap().clone();
    ended.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(ended, [connection("a", &[]), connection("b", &["red"])]);
    let held = |gateway: &HeldSockets| command("HKEYS", gateway.keys.sockets(&gateway.gateway));
    assert!(redis.run::<Vec<String>>(held(&dead)).await?.is_empty());
    assert_eq!(redis.run::<Vec<String>>(held(&live)).await?, ["c"]);
    Ok(())
}

#[derive(Default)]
struct Delivered(Mutex<Vec<ActorSocketConnection>>);

#[async_trait]
impl SocketDisconnects for Delivered {
    async fn disconnect(&self, _: &ActorKey, event: ActorSocketEvent) -> Result<()> {
        let ActorSocketEvent::Disconnect {
            connection,
            code: 1006,
            was_clean: false,
            ..
        } = event
        else {
            anyhow::bail!("expected an abnormal disconnect");
        };
        self.0.lock().unwrap().push(connection);
        Ok(())
    }
}

fn reaper(redis: &Redis, namespace: &str, delivered: &Arc<Delivered>) -> SocketReaper {
    SocketReaper {
        redis: redis.clone(),
        keys: Keys {
            namespace: namespace.to_owned(),
        },
        disconnects: delivered.clone(),
    }
}

fn connection(id: &str, tags: &[&str]) -> ActorSocketConnection {
    ActorSocketConnection {
        id: id.into(),
        metadata: serde_json::json!({"user": id}),
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
    }
}

fn command(name: &str, key: String) -> redis::Cmd {
    let mut command = redis::cmd(name);
    command.arg(key);
    command
}
