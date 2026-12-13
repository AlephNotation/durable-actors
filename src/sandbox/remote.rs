use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;

use super::*;
use super::{
    connections::HostConnections,
    secrets::{CustomerSecrets, SecretResolver},
};

pub(crate) struct RemoteSandboxProvider {
    name: &'static str,
    cluster: Arc<dyn SandboxCluster>,
    secrets: Arc<dyn SecretResolver>,
    assignment: Arc<dyn HostAssignment>,
    prestarts: Mutex<HashMap<String, Start>>,
}

/// A project's secrets, and the milliseconds resolving them took.
type Secrets = (CustomerSecrets, u64);
type SecretFetch = tokio::task::JoinHandle<Result<Secrets>>;
pub(super) type Assigned = (SpareHandle, ActorHostHandle);

/// A VM started for one host. Its create carries the host's assignment once `assignment` sends
/// it; dropping `assignment` abandons the VM.
struct Start {
    created: tokio::task::JoinHandle<Result<Assigned>>,
    assignment: tokio::sync::oneshot::Sender<Vec<u8>>,
    secrets: SecretFetch,
    began: std::time::Instant,
}

fn joined<T>(task: std::result::Result<Result<T>, tokio::task::JoinError>) -> Result<T> {
    task.unwrap_or_else(|error| Err(error.into()))
}

impl RemoteSandboxProvider {
    pub(super) fn new(
        name: &'static str,
        cluster: Arc<dyn SandboxCluster>,
        secrets: Arc<dyn SecretResolver>,
        connections: HostConnections,
    ) -> Result<Self> {
        Ok(Self {
            name,
            cluster,
            secrets,
            assignment: Arc::new(HttpAssignment(connections)),
            prestarts: Mutex::default(),
        })
    }

    /// The host's sandbox, created while the secrets its assignment carries resolve. Secrets that
    /// fail fail the start, and the sandbox is retired once it exists.
    async fn spare_and_secrets(
        &self,
        request: &EnsureHostRequest,
    ) -> Result<(SpareHandle, Result<Secrets>)> {
        let secrets = self.secret_fetch(request)?;
        if let Some(spare) = &request.spare {
            self.abandon_prestart(&actor_sandbox_name(&request.session_id));
            return Ok((spare.clone(), joined(secrets.await)));
        }
        let mut creation = self.spare_creation(request)?;
        tokio::pin!(secrets);
        tokio::select! {
            resolved = &mut secrets => match joined(resolved) {
                Ok(secrets) => Ok((joined(creation.await)?, Ok(secrets))),
                Err(error) => {
                    let cluster = self.cluster.clone();
                    tokio::spawn(async move {
                        if let Ok(Ok(spare)) = creation.await
                            && let Err(cleanup) = cluster.retire_spare(&spare).await
                        {
                            tracing::warn!(%cleanup, resource = %spare.resource_id, "failed to retire unassigned sandbox");
                        }
                    });
                    Err(error)
                }
            },
            created = &mut creation => Ok((joined(created)?, joined(secrets.await))),
        }
    }

    /// A new sandbox created in its own task, so it can be retired if the start fails first.
    fn spare_creation(
        &self,
        request: &EnsureHostRequest,
    ) -> Result<tokio::task::JoinHandle<Result<SpareHandle>>> {
        validate_image(&request.image_ref)?;
        let (cluster, create) = (self.cluster.clone(), spare_request(request));
        Ok(tokio::spawn(
            async move { cluster.create_spare(&create).await },
        ))
    }

    fn start_for(&self, request: &EnsureHostRequest) -> Result<Start> {
        let name = actor_sandbox_name(&request.session_id);
        if let Some(start) = self.prestarts.lock().unwrap().remove(&name) {
            return Ok(start);
        }
        Ok(self.start(spare_request(request), self.secret_fetch(request)?))
    }

    fn start(&self, request: CreateSpareRequest, secrets: SecretFetch) -> Start {
        let cluster = self.cluster.clone();
        let (assignment, pending) = tokio::sync::oneshot::channel();
        let created = tokio::spawn(async move {
            validate_image(&request.image_ref)?;
            cluster.create_assigned(&request, pending).await
        });
        Start {
            created,
            assignment,
            secrets,
            began: std::time::Instant::now(),
        }
    }

    /// Starts the host's VM, or takes the one prestarted for it, and sends its assignment once the
    /// secrets resolve.
    async fn start_assigned(&self, request: &EnsureHostRequest) -> Result<ActorHostHandle> {
        let started_at_ms = now_ms()?;
        let start = self.start_for(request)?;
        let (secrets, secrets_ms) = joined(start.secrets.await)?;
        let assignment = assignment::AssignmentRequest {
            environment: assignment_environment(request, None)?,
            secrets,
            operation: request.initial_operation.clone(),
        };
        let sent = start.began.elapsed();
        let _ = start.assignment.send(serde_json::to_vec(&assignment)?);
        drop(assignment);
        let has_operation = request.initial_operation.is_some();
        let (spare, mut handle) =
            joined(start.created.await).map_err(|error| unknown_only_with(error, has_operation))?;
        let created = start.began.elapsed();
        if let Err(error) = validate_assigned(request, &spare, &handle) {
            if let Err(cleanup) = self.retire_spare(&spare).await {
                tracing::warn!(%cleanup, resource = %spare.resource_id, "failed to retire assigned sandbox");
            }
            return Err(error);
        }
        let completed_at_ms = now_ms()?;
        handle.provisioning = Some(ActorHostProvisioning {
            provider: self.name.into(),
            node: spare.node.clone(),
            resource_id: spare.resource_id,
            reused: false,
            started_at_ms,
            completed_at_ms,
            secrets_ms: Some(secrets_ms),
            assignment_sent: Some(sent),
            created: Some(created),
            input_parsed_at_ms: None,
            sdk_loaded_at_ms: None,
            resources_resolved_at_ms: None,
            sandbox_scheduled_at_ms: None,
            host_ready_observed_at_ms: Some(completed_at_ms),
            route_read_at_ms: None,
            command_spawned_at_ms: None,
            request_written_at_ms: None,
            process_completed_at_ms: None,
            response_decoded_at_ms: None,
        });
        Ok(handle)
    }

    fn secret_fetch(&self, request: &EnsureHostRequest) -> Result<SecretFetch> {
        let actor = request.actor.as_ref().context("actor identity required")?;
        Ok(self.fetch_secrets(&actor.project_id, &request.secret_refs))
    }

    fn fetch_secrets(&self, project_id: &str, revision: &[String]) -> SecretFetch {
        let secrets = self.secrets.clone();
        let (project_id, revision) = (project_id.to_owned(), revision.to_vec());
        tokio::spawn(async move {
            let started = std::time::Instant::now();
            let secrets = secrets.resolve(&project_id, &revision).await?;
            Ok((secrets, started.elapsed().as_millis() as u64))
        })
    }

    async fn assign(
        &self,
        request: &EnsureHostRequest,
        spare: &SpareHandle,
        secrets: CustomerSecrets,
    ) -> Result<ActorHostHandle> {
        ensure!(
            spare.canonical_region == request.canonical_region,
            "spare region mismatch"
        );
        let environment = assignment_environment(request, Some(spare))?;
        let handle = self
            .assignment
            .assign(
                spare,
                environment,
                secrets,
                request.initial_operation.clone(),
            )
            .await?;
        validate_assigned(request, spare, &handle)?;
        Ok(handle)
    }
}

fn validate_assigned(
    request: &EnsureHostRequest,
    spare: &SpareHandle,
    handle: &ActorHostHandle,
) -> Result<()> {
    let validated = (|| -> Result<()> {
        ensure!(
            request.initial_operation.is_none() || handle.initial_reply.is_some(),
            "assignment omitted operation result"
        );
        let lease = handle
            .lease
            .as_ref()
            .context("assigned host did not acquire ownership")?;
        ensure!(
            handle.host_id == request.host_id
                && lease.id == request.host_id
                && lease.session_id == request.session_id
                && lease.expires_at_ms > now_ms()?
                && handle.owner_epoch > 0
                && handle.route == spare.route
                && lease.route == spare.route
                && handle.canonical_region == request.canonical_region,
            "assigned host identity mismatch"
        );
        Ok(())
    })();
    validated.map_err(|error| {
        if handle.initial_reply.is_some() || request.initial_operation.is_some() {
            error.context(assignment::AssignmentOutcomeUnknown)
        } else {
            error
        }
    })
}

/// Only an assignment carrying a call has an outcome its caller must not repeat.
fn unknown_only_with(error: anyhow::Error, has_operation: bool) -> anyhow::Error {
    if has_operation || !error.is::<assignment::AssignmentOutcomeUnknown>() {
        return error;
    }
    anyhow::anyhow!("{error:#}")
}

#[async_trait]
impl SandboxProvider for RemoteSandboxProvider {
    async fn prewarm_spares(&self, spares: &[SpareHandle]) {
        self.assignment.prewarm(spares).await;
    }

    async fn create_spare(&self, request: &CreateSpareRequest) -> Result<SpareHandle> {
        validate_image(&request.image_ref)?;
        self.cluster.create_spare(request).await
    }

    async fn retire_spare(&self, request: &SpareHandle) -> Result<()> {
        self.cluster.retire_spare(request).await
    }

    fn retirement_proves_stop(&self) -> bool {
        self.cluster.retirement_proves_stop()
    }

    async fn stopped_spares(&self, spares: &[SpareHandle]) -> Result<Vec<String>> {
        self.cluster.stopped_spares(spares).await
    }

    async fn reap_finished(&self) -> Result<()> {
        self.cluster.reap_finished().await
    }

    fn prestart(&self, request: CreateSpareRequest, secret_refs: &[String]) {
        let Some(placement) = &request.placement else {
            return;
        };
        if !self.cluster.starts_for_actors() {
            return;
        }
        let secrets = self.fetch_secrets(&placement.actor.project_id, secret_refs);
        let name = request.name.clone();
        let start = self.start(request, secrets);
        self.prestarts.lock().unwrap().insert(name, start);
    }

    /// Dropping the start's assignment abandons its VM.
    fn abandon_prestart(&self, name: &str) {
        self.prestarts.lock().unwrap().remove(name);
    }

    fn prepare_sizes(&self, resources: Vec<super::ResourceLimits>) {
        self.cluster.prepare_sizes(resources);
    }

    async fn ensure_host(&self, request: &EnsureHostRequest) -> Result<ActorHostHandle> {
        if request.spare.is_none() && self.cluster.starts_for_actors() {
            return self.start_assigned(request).await;
        }
        let started_at_ms = now_ms()?;
        let reused = request.spare.is_some();
        let (spare, secrets) = self.spare_and_secrets(request).await?;
        let spare_ready_at_ms = now_ms()?;
        self.cluster.claimed(&spare);
        let result = async {
            let (secrets, secrets_ms) = secrets?;
            let handle = self.assign(request, &spare, secrets).await?;
            anyhow::Ok((handle, secrets_ms))
        }
        .await;
        match result {
            Ok((mut handle, secrets_ms)) => {
                let completed_at_ms = now_ms()?;
                handle.provisioning = Some(ActorHostProvisioning {
                    provider: self.name.into(),
                    node: spare.node.clone(),
                    resource_id: spare.resource_id,
                    reused,
                    started_at_ms,
                    completed_at_ms,
                    secrets_ms: Some(secrets_ms),
                    assignment_sent: None,
                    created: None,
                    input_parsed_at_ms: None,
                    sdk_loaded_at_ms: None,
                    resources_resolved_at_ms: None,
                    sandbox_scheduled_at_ms: Some(spare_ready_at_ms),
                    host_ready_observed_at_ms: Some(completed_at_ms),
                    route_read_at_ms: None,
                    command_spawned_at_ms: None,
                    request_written_at_ms: None,
                    process_completed_at_ms: None,
                    response_decoded_at_ms: None,
                });
                Ok(handle)
            }
            Err(error) => {
                if let Err(cleanup) = self.retire_spare(&spare).await {
                    tracing::warn!(%cleanup, resource = %spare.resource_id, "failed to retire assigned sandbox");
                }
                Err(error)
            }
        }
    }

    async fn terminate_hosts(&self, _: &TerminateHostsRequest) -> Result<HostTermination> {
        anyhow::bail!("remote hosts must be retired through the durable spare registry")
    }
}

/// Without `spare`, the sandbox's own daemon names the host's route.
fn assignment_environment(
    request: &EnsureHostRequest,
    spare: Option<&SpareHandle>,
) -> Result<HashMap<String, String>> {
    let artifact = request
        .code_snapshot
        .as_deref()
        .context("compiled GCS code artifact required")?;
    let manifest = crate::bundle::ActorBundle::decode(artifact)?;
    let actor = request.actor.as_ref().context("actor identity required")?;
    actor.validate()?;
    let mut environment = HashMap::from([
        ("DURABLE_ACTORS_PROCESS_ROLE".into(), "host".into()),
        (
            "DURABLE_ACTORS_HOST_RESOURCES".into(),
            serde_json::to_string(&request.resources)?,
        ),
        (
            "DURABLE_ACTORS_HOST_TOKEN".into(),
            host_token(request, spare)?,
        ),
        (
            "DURABLE_ACTORS_JWT_PUBLIC_KEYS".into(),
            request.jwt_public_keys.clone(),
        ),
        (
            "DURABLE_ACTORS_CONTROL_PLANE_URL".into(),
            request.control_plane_url.clone(),
        ),
        (
            "DURABLE_ACTORS_JWT_ISSUER".into(),
            request.jwt_issuer.clone(),
        ),
        (
            "DURABLE_ACTORS_INVOKE_JWT_AUDIENCE".into(),
            request.invocation_jwt_audience.clone(),
        ),
        ("DURABLE_ACTORS_HOST_ID".into(), request.host_id.to_string()),
        (
            "DURABLE_ACTORS_SESSION_ID".into(),
            request.session_id.clone(),
        ),
        (
            "DURABLE_ACTORS_REGION".into(),
            request.canonical_region.clone(),
        ),
        ("DURABLE_ACTORS_HOST_BIND".into(), "0.0.0.0:7101".into()),
        (
            "DURABLE_ACTORS_HOST_IDLE_TIMEOUT_MS".into(),
            request.host_idle_timeout_ms.to_string(),
        ),
        (
            "DURABLE_ACTORS_EXECUTOR_SOCKET".into(),
            "/tmp/durable-actors-executor.sock".into(),
        ),
        (
            "DURABLE_ACTORS_ENTRYPOINT".into(),
            format!("/customer/{}", manifest.entrypoint()?),
        ),
        ("DURABLE_ACTORS_CODE_ARTIFACT".into(), artifact.into()),
        ("DURABLE_ACTORS_ACTOR".into(), serde_json::to_string(actor)?),
        (
            "DURABLE_ACTORS_RUNTIME_CONFIG".into(),
            request
                .runtime_config
                .clone()
                .context("host storage configuration required")?,
        ),
    ]);
    if let Some(claim) = &request.ownership_claim {
        environment.insert("DURABLE_ACTORS_OWNERSHIP_CLAIM".into(), claim.clone());
    }
    if let Some(timeout) = request.host_request_timeout_ms {
        environment.insert(
            "DURABLE_ACTORS_HOST_REQUEST_TIMEOUT_MS".into(),
            timeout.to_string(),
        );
    }
    if let Some(spare) = spare {
        environment.insert("DURABLE_ACTORS_HOST_ROUTE".into(), spare.route.clone());
    }
    Ok(environment)
}

fn spare_request(request: &EnsureHostRequest) -> CreateSpareRequest {
    CreateSpareRequest {
        control_plane_url: Some(request.control_plane_url.clone()),
        otlp_endpoint: request.otlp_endpoint.clone(),
        kind: SpareKind::Actor,
        name: actor_sandbox_name(&request.session_id),
        image_ref: request.image_ref.clone(),
        canonical_region: request.canonical_region.clone(),
        resources: request.resources.clone(),
        placement: request.actor.clone().map(|actor| SparePlacement {
            actor,
            reserve_cpu: request.reserve_cpu,
            node: request.preferred_node.clone(),
            code: request.code_snapshot.clone(),
        }),
    }
}

/// The host's token, naming the slot of a sandbox created for it now that its pod has a UID.
fn host_token(request: &EnsureHostRequest, spare: Option<&SpareHandle>) -> Result<String> {
    match (
        &request.slot_token,
        spare.and_then(|spare| crate::sandbox::slot_of(&spare.resource_id)),
    ) {
        (Some(token), Some(slot)) => (token.0)(slot),
        _ => Ok(request.host_token.clone()),
    }
}

pub(crate) fn validate_image(image: &str) -> Result<()> {
    let (name, digest) = image
        .rsplit_once("@sha256:")
        .context("container image must be pinned to a sha256 digest")?;
    ensure!(
        !name.is_empty()
            && !name.chars().any(char::is_whitespace)
            && digest.len() == 64
            && digest.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid container image digest"
    );
    Ok(())
}

fn now_ms() -> Result<u64> {
    crate::clock::Clock::now_ms(&crate::clock::SystemClock)
}

#[async_trait]
pub(super) trait SandboxCluster: Send + Sync {
    async fn stopped_spares(&self, spares: &[SpareHandle]) -> Result<Vec<String>>;
    async fn reap_finished(&self) -> Result<()> {
        Ok(())
    }
    async fn create_spare(&self, request: &CreateSpareRequest) -> Result<SpareHandle>;
    /// Starts a VM for one host and hands it `assignment` once that arrives.
    async fn create_assigned(
        &self,
        _request: &CreateSpareRequest,
        _assignment: tokio::sync::oneshot::Receiver<Vec<u8>>,
    ) -> Result<Assigned> {
        anyhow::bail!("this cluster starts no VM for one host")
    }
    /// Runs as `spare` is handed to an actor, without delaying the assignment.
    fn claimed(&self, _spare: &SpareHandle) {}
    fn prepare_sizes(&self, _resources: Vec<super::ResourceLimits>) {}
    fn starts_for_actors(&self) -> bool {
        false
    }
    async fn retire_spare(&self, spare: &SpareHandle) -> Result<()>;
    fn retirement_proves_stop(&self) -> bool {
        false
    }
}

#[async_trait]
trait HostAssignment: Send + Sync {
    async fn prewarm(&self, _spares: &[SpareHandle]) {}

    async fn assign(
        &self,
        spare: &SpareHandle,
        environment: HashMap<String, String>,
        secrets: CustomerSecrets,
        operation: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle>;
}

struct HttpAssignment(HostConnections);
#[async_trait]
impl HostAssignment for HttpAssignment {
    async fn prewarm(&self, spares: &[SpareHandle]) {
        use futures_util::StreamExt;

        futures_util::stream::iter(spares)
            .for_each_concurrent(16, |spare| self.0.prewarm(spare))
            .await;
    }

    async fn assign(
        &self,
        spare: &SpareHandle,
        environment: HashMap<String, String>,
        secrets: CustomerSecrets,
        operation: Option<assignment::InitialOperation>,
    ) -> Result<ActorHostHandle> {
        let has_operation = operation.is_some();
        let mut request = self
            .0
            .client
            .post(format!(
                "{}/assign",
                spare.control_route.trim_end_matches('/')
            ))
            .bearer_auth(&spare.control_token)
            .json(&assignment::AssignmentRequest {
                environment,
                secrets,
                operation,
            });
        // An operation's call runs inside the assignment, which the host ends at the call's time
        // limit like a call to a ready host: keep-alive pings notice a sandbox that is gone.
        if !has_operation {
            request = request.timeout(assignment::ASSIGNMENT_TIMEOUT);
        }
        let response = request.send().await.map_err(|error| {
            if has_operation && !error.is_connect() {
                anyhow::Error::new(error).context(assignment::AssignmentOutcomeUnknown)
            } else {
                error.into()
            }
        })?;
        if assignment::declined_before_execution(response.status()) {
            return Err(assignment::declined(response).await);
        }
        let result = async {
            let handle: ActorHostHandle = response
                .error_for_status()?
                .json()
                .await
                .context("decode host assignment")?;
            ensure!(
                !has_operation || handle.initial_reply.is_some(),
                "assignment omitted operation result"
            );
            Ok(handle)
        }
        .await;
        result.map_err(|error: anyhow::Error| {
            if has_operation {
                error.context(assignment::AssignmentOutcomeUnknown)
            } else {
                error
            }
        })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/sandbox/remote.rs"]
mod tests;
