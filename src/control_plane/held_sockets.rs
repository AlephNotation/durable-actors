//! The sockets each gateway holds, recorded in Redis so that when a gateway dies, a control plane
//! runs their `onDisconnect`.

use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::Result;
use async_trait::async_trait;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::{
    actor::{ActorKey, ActorSocketConnection, ActorSocketEvent},
    redis_client::Redis,
};

const ALIVE_INTERVAL: Duration = Duration::from_secs(5);
const ALIVE_TTL: Duration = Duration::from_secs(15);
const REAP_INTERVAL: Duration = Duration::from_secs(10);
// Long enough to end every socket of a gateway; a reaper that dies leaves the rest to the next.
const CLAIM_TTL: Duration = Duration::from_secs(300);
const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DISCONNECT_ATTEMPTS: usize = 3;
const CONCURRENT_DISCONNECTS: usize = 32;

/// One gateway's open sockets, with a liveness key it refreshes while it runs.
pub(super) struct HeldSockets {
    redis: Redis,
    keys: Keys,
    gateway: String,
}

impl HeldSockets {
    pub(super) fn new(redis: Redis, namespace: &str) -> Self {
        Self {
            redis,
            keys: Keys {
                namespace: namespace.to_owned(),
            },
            gateway: uuid::Uuid::new_v4().to_string(),
        }
    }

    /// Records the socket as it is now; call again when its tags or metadata change.
    pub(super) async fn hold(
        &self,
        actor: &ActorKey,
        connection: &ActorSocketConnection,
    ) -> Result<()> {
        let held = serde_json::to_string(&HeldSocket {
            actor: actor.clone(),
            connection: connection.clone(),
        })?;
        let mut command = redis::cmd("HSET");
        command
            .arg(self.keys.sockets(&self.gateway))
            .arg(&connection.id)
            .arg(held);
        self.redis.run::<()>(command).await
    }

    pub(super) async fn release(&self, connection_id: &str) -> Result<()> {
        let mut command = redis::cmd("HDEL");
        command
            .arg(self.keys.sockets(&self.gateway))
            .arg(connection_id);
        self.redis.run::<()>(command).await
    }

    pub(super) async fn keep_alive(self: Arc<Self>, stop: CancellationToken) {
        let mut ticks = tokio::time::interval(ALIVE_INTERVAL);
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = ticks.tick() => if let Err(error) = self.beat().await {
                    tracing::warn!(error = %format!("{error:#}"), "socket gateway liveness was not refreshed");
                },
            }
        }
    }

    async fn beat(&self) -> Result<()> {
        let mut commands = redis::pipe();
        commands
            .cmd("SET")
            .arg(self.keys.alive(&self.gateway))
            .arg(1)
            .arg("PX")
            .arg(ALIVE_TTL.as_millis() as u64)
            .ignore();
        commands
            .cmd("SADD")
            .arg(self.keys.holders())
            .arg(&self.gateway)
            .ignore();
        self.redis.run_all::<()>(commands).await
    }
}

/// Where a reaper sends the `onDisconnect` of a socket whose gateway died.
#[async_trait]
pub(super) trait SocketDisconnects: Send + Sync {
    async fn disconnect(&self, actor: &ActorKey, event: ActorSocketEvent) -> Result<()>;
}

/// Ends the sockets of gateways whose liveness key expired. One reaper claims each gateway.
pub(super) struct SocketReaper {
    redis: Redis,
    keys: Keys,
    disconnects: Arc<dyn SocketDisconnects>,
}

impl SocketReaper {
    pub(super) fn start(
        redis: Redis,
        namespace: &str,
        disconnects: Arc<dyn SocketDisconnects>,
        stop: CancellationToken,
    ) {
        let reaper = Self {
            redis,
            keys: Keys {
                namespace: namespace.to_owned(),
            },
            disconnects,
        };
        tokio::spawn(reaper.run(stop));
    }

    async fn run(self, stop: CancellationToken) {
        let mut ticks = tokio::time::interval(REAP_INTERVAL);
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = ticks.tick() => if let Err(error) = self.reap().await {
                    tracing::warn!(error = %format!("{error:#}"), "sockets of stopped gateways were not reaped");
                },
            }
        }
    }

    async fn reap(&self) -> Result<()> {
        for gateway in self.dead_gateways().await? {
            if self.claim(&gateway).await? {
                self.end_sockets(&gateway).await?;
            }
        }
        Ok(())
    }

    async fn dead_gateways(&self) -> Result<Vec<String>> {
        let mut members = redis::cmd("SMEMBERS");
        members.arg(self.keys.holders());
        let gateways: Vec<String> = self.redis.run(members).await?;
        if gateways.is_empty() {
            return Ok(gateways);
        }
        let mut exists = redis::pipe();
        for gateway in &gateways {
            exists.cmd("EXISTS").arg(self.keys.alive(gateway));
        }
        let alive: Vec<bool> = self.redis.run_all(exists).await?;
        Ok(gateways
            .into_iter()
            .zip(alive)
            .filter_map(|(gateway, alive)| (!alive).then_some(gateway))
            .collect())
    }

    async fn claim(&self, gateway: &str) -> Result<bool> {
        let mut command = redis::cmd("SET");
        command
            .arg(self.keys.reaping(gateway))
            .arg(1)
            .arg("NX")
            .arg("PX")
            .arg(CLAIM_TTL.as_millis() as u64);
        Ok(self.redis.run::<Option<String>>(command).await?.is_some())
    }

    async fn end_sockets(&self, gateway: &str) -> Result<()> {
        let mut command = redis::cmd("HGETALL");
        command.arg(self.keys.sockets(gateway));
        let held: HashMap<String, String> = self.redis.run(command).await?;
        futures_util::stream::iter(held)
            .for_each_concurrent(CONCURRENT_DISCONNECTS, |(id, held)| {
                self.end_socket(gateway, id, held)
            })
            .await;
        let mut command = redis::cmd("SREM");
        command.arg(self.keys.holders()).arg(gateway);
        self.redis.run::<()>(command).await
    }

    async fn end_socket(&self, gateway: &str, id: String, held: String) {
        match serde_json::from_str::<HeldSocket>(&held) {
            Ok(held) => self.disconnect(held).await,
            Err(error) => tracing::warn!(%error, "ignored an unreadable held socket"),
        }
        let mut command = redis::cmd("HDEL");
        command.arg(self.keys.sockets(gateway)).arg(id);
        if let Err(error) = self.redis.run::<()>(command).await {
            tracing::warn!(error = %format!("{error:#}"), "a reaped socket was not released");
        }
    }

    async fn disconnect(&self, held: HeldSocket) {
        for _ in 0..DISCONNECT_ATTEMPTS {
            let event = ActorSocketEvent::Disconnect {
                connection: held.connection.clone(),
                code: 1006,
                reason: "socket gateway stopped".into(),
                was_clean: false,
            };
            let delivered = tokio::time::timeout(
                DISCONNECT_TIMEOUT,
                self.disconnects.disconnect(&held.actor, event),
            )
            .await;
            if matches!(delivered, Ok(Ok(()))) {
                return;
            }
        }
        tracing::warn!(actor = %held.actor.storage_key().as_str(), connection_id = %held.connection.id,
            "onDisconnect of a stopped gateway's socket was not delivered");
    }
}

#[derive(Serialize, Deserialize)]
struct HeldSocket {
    actor: ActorKey,
    connection: ActorSocketConnection,
}

struct Keys {
    namespace: String,
}

impl Keys {
    fn holders(&self) -> String {
        format!("{}:holders", self.namespace)
    }

    fn alive(&self, gateway: &str) -> String {
        format!("{}:alive:{gateway}", self.namespace)
    }

    fn sockets(&self, gateway: &str) -> String {
        format!("{}:held:{gateway}", self.namespace)
    }

    fn reaping(&self, gateway: &str) -> String {
        format!("{}:reaping:{gateway}", self.namespace)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/held_sockets.rs"]
mod tests;
