use super::*;
use crate::host::HostId;

impl SparePool {
    pub(super) async fn forget_stopped(&self) -> Result<()> {
        // Capture identities before observing Kubernetes so concurrent activations are never pruned.
        let rows = self.store.0.connection().await?.query(
            "SELECT name, handle FROM durable_actors_spares WHERE status IN ('ready', 'active') AND kind = $1",
            &[&self.config.kind.as_str()],
        ).await?;
        self.forget_stopped_among(&rows).await
    }

    /// Releases the leases of `host` and the other hosts on its node once the provider confirms
    /// their sandboxes stopped, without waiting for the next sweep.
    pub(crate) async fn forget_if_stopped(&self, host: &str) -> Result<()> {
        let rows = self.store.0.connection().await?.query(
            "WITH failed AS (SELECT handle::jsonb->>'node' AS node FROM durable_actors_spares WHERE host_id = $2) \
             SELECT name, handle FROM durable_actors_spares WHERE status IN ('ready', 'active') AND kind = $1 \
             AND (host_id = $2 OR handle::jsonb->>'node' IN (SELECT node FROM failed WHERE node <> ''))",
            &[&self.config.kind.as_str(), &host],
        ).await?;
        self.forget_stopped_among(&rows).await
    }

    async fn forget_stopped_among(&self, rows: &[tokio_postgres::Row]) -> Result<()> {
        let spares = rows.iter().map(decode_handle).collect::<Result<Vec<_>>>()?;
        if spares.is_empty() {
            return Ok(());
        }
        let stopped = tokio::time::timeout(
            Duration::from_secs(30),
            self.provider.stopped_spares(&spares),
        )
        .await
        .context("sandbox inspection timed out")??;
        let stopped = self.store.0.connection().await?.query(
            "SELECT name, host_id, project_id, actor_name, actor_id FROM durable_actors_spares \
             WHERE status IN ('ready', 'active') AND kind = $1 AND handle::json->>'resourceId' = ANY($2)",
            &[&self.config.kind.as_str(), &stopped],
        ).await?;
        // Releasing a lease takes a connection from the same pool, so none is held across it.
        let released = self.release_leases(&stopped).await;
        self.store.0.connection().await?.execute(
            "DELETE FROM durable_actors_spares WHERE status IN ('ready', 'active') AND kind = $1 AND name = ANY($2)",
            &[&self.config.kind.as_str(), &released],
        ).await?;
        Ok(())
    }

    /// A stopped host can't give up its lease; a failed release keeps the record for the next
    /// sweep.
    pub(super) async fn release_leases(&self, stopped: &[tokio_postgres::Row]) -> Vec<String> {
        let mut released = Vec::new();
        for row in stopped {
            if let (Some(leases), Some((actor, host, session))) =
                (&self.abandoned_leases, assigned_host(row))
                && let Err(error) = leases.release(&actor, &host, session.as_deref()).await
            {
                warn!(error = %format!("{error:#}"), host = host.as_str(), "stopped host's lease not released");
                continue;
            }
            released.push(row.get("name"));
        }
        released
    }
}

/// A pool spare's name carries no session, unlike a sandbox reserved for one host.
fn assigned_host(row: &tokio_postgres::Row) -> Option<(ActorKey, HostId, Option<String>)> {
    let session = crate::sandbox::actor_sandbox_session(row.get("name")).map(str::to_owned);
    let actor = ActorKey {
        project_id: row.get::<_, Option<String>>("project_id")?,
        actor_name: row.get::<_, Option<String>>("actor_name")?,
        actor_id: row.get::<_, Option<String>>("actor_id")?,
    };
    let host = HostId::new(row.get::<_, Option<String>>("host_id")?);
    Some((actor, host, session))
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/pool_cleanup.rs"]
mod tests;
