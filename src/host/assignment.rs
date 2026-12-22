use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, oneshot};

use super::process::HostReadiness;
use crate::sandbox::{
    assignment::{
        AssignmentDecline, AssignmentRequest, DeclineReason, InitialOperation, InitialRequest,
    },
    secrets::CustomerSecrets,
};

pub(super) struct Assignment {
    pub environment: HashMap<String, String>,
    pub secrets: CustomerSecrets,
    pub operation: Option<InitialOperation>,
    pub ready: oneshot::Sender<Readiness>,
}

pub(super) type Readiness = Result<HostReadiness, AssignmentDecline>;

pub(super) fn decline(readiness: Option<oneshot::Sender<Readiness>>) {
    send_decline(readiness, AssignmentDecline::default());
}

/// Declines with what the customer's code said if `error` is its failure to load.
pub(super) fn decline_for(readiness: Option<oneshot::Sender<Readiness>>, error: &anyhow::Error) {
    let decline = match error.downcast_ref::<crate::actor::CodeLoadFailed>() {
        Some(failed) => AssignmentDecline::new(DeclineReason::CodeLoadFailed, &failed.0),
        None => AssignmentDecline::default(),
    };
    send_decline(readiness, decline);
}

fn send_decline(readiness: Option<oneshot::Sender<Readiness>>, decline: AssignmentDecline) {
    if let Some(readiness) = readiness {
        let _ = readiness.send(Err(decline));
    }
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum AssignmentInput {
    Request(AssignmentRequest),
    Environment(HashMap<String, String>),
}

struct AssignmentState {
    authorization: String,
    ready: Arc<AtomicBool>,
    pending: Mutex<Option<oneshot::Sender<Assignment>>>,
}

#[cfg(test)]
pub(super) fn router(token: String, pending: oneshot::Sender<Assignment>) -> Router {
    router_with_ready(token, Arc::new(AtomicBool::new(true)), pending)
}

pub(super) fn router_with_ready(
    token: String,
    ready: Arc<AtomicBool>,
    pending: oneshot::Sender<Assignment>,
) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(readyz))
        .route("/assign", post(assign))
        .layer(DefaultBodyLimit::disable())
        .with_state(Arc::new(AssignmentState {
            authorization: format!("Bearer {token}"),
            ready,
            pending: Mutex::new(Some(pending)),
        }))
}

async fn readyz(State(state): State<Arc<AssignmentState>>) -> StatusCode {
    if state.ready.load(Ordering::Acquire) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn assign(
    State(state): State<Arc<AssignmentState>>,
    headers: HeaderMap,
    Json(input): Json<AssignmentInput>,
) -> Result<Json<HostReadiness>, Declined> {
    use DeclineReason::{AlreadyAssigned, HostStartFailed, InvalidAssignment, Unauthorized};
    let unauthorized = || declined(StatusCode::UNAUTHORIZED, Unauthorized);
    let supplied = headers.get("authorization").ok_or_else(unauthorized)?;
    if !bool::from(state.authorization.as_bytes().ct_eq(supplied.as_bytes())) {
        return Err(unauthorized());
    }
    let (environment, secrets, operation) = match input {
        AssignmentInput::Request(request) => {
            (request.environment, request.secrets, request.operation)
        }
        AssignmentInput::Environment(environment) => (environment, Default::default(), None),
    };
    if let Some(operation) = &operation {
        validate_operation(&environment, operation)
            .map_err(|_| declined(StatusCode::BAD_REQUEST, InvalidAssignment))?;
    }
    let pending = state
        .pending
        .lock()
        .await
        .take()
        .ok_or_else(|| declined(StatusCode::CONFLICT, AlreadyAssigned))?;
    let (ready, receive) = oneshot::channel();
    pending
        .send(Assignment {
            environment,
            secrets,
            operation,
            ready,
        })
        .map_err(|_| declined(StatusCode::SERVICE_UNAVAILABLE, HostStartFailed))?;
    match receive.await {
        Ok(Ok(ready)) => Ok(Json(ready)),
        Ok(Err(decline)) => Err((StatusCode::CONFLICT, Json(decline))),
        Err(_) => Err(declined(StatusCode::SERVICE_UNAVAILABLE, HostStartFailed)),
    }
}

type Declined = (StatusCode, Json<AssignmentDecline>);

fn declined(status: StatusCode, reason: DeclineReason) -> Declined {
    (status, Json(AssignmentDecline::new(reason, "")))
}

fn validate_operation(
    environment: &HashMap<String, String>,
    operation: &InitialOperation,
) -> anyhow::Result<()> {
    use anyhow::{Context, ensure};
    let actor: crate::actor::ActorKey = serde_json::from_str(
        environment
            .get("DURABLE_ACTORS_ACTOR")
            .context("actor identity missing")?,
    )?;
    let requested = match &operation.request {
        InitialRequest::Invoke { invocation, .. } => {
            invocation.validate()?;
            &invocation.actor
        }
        InitialRequest::Socket { invocation } => {
            invocation.actor.validate()?;
            &invocation.actor
        }
    };
    ensure!(requested == &actor, "assignment operation actor mismatch");
    ensure!(
        operation.routing_ms.is_finite() && operation.routing_ms >= 0.0,
        "invalid routing time"
    );
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/host/assignment.rs"]
mod tests;
