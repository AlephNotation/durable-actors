//! A create's body may hold two lines: the VM, read at once so its restore starts, then its host's
//! assignment, sent once the control plane has it. This node hands the assignment to the host and
//! answers with the host's reply, so no second request crosses the network.

use std::{sync::Arc, time::Instant};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use axum::{
    Json,
    body::{Body, Bytes},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use futures_util::{Stream, StreamExt};

use super::super::api::CreateVm;
use super::vms::CreateError;
use crate::sandbox::{
    SpareHandle,
    assignment::{ASSIGNMENT_TIMEOUT, AssignmentRequest},
};

const MAX_CREATE_BYTES: usize = 64 << 10;
const MAX_DECLINE_BYTES: usize = 64 << 10;
/// Bounds a control plane that started a VM and then went quiet.
const ASSIGNMENT_WAIT: std::time::Duration = std::time::Duration::from_secs(60);
/// Set on answers that come from the host, or that cannot say whether the host had the assignment.
pub(crate) const OUTCOME: &str = "x-assignment-outcome";

#[async_trait]
pub(super) trait Starter: Send + Sync + 'static {
    /// An `assigned` VM's assignment follows in the same request.
    async fn start(
        &self,
        request: CreateVm,
        received: Instant,
        assigned: bool,
    ) -> Result<SpareHandle, CreateError>;
    /// The VM's assignment arrived, and goes to its host next.
    fn assigned(&self, name: &str, assignment: &AssignmentRequest);
    async fn retire(&self, name: &str);
}

#[derive(serde::Serialize)]
struct Assigned<'a> {
    spare: &'a SpareHandle,
    host: &'a serde_json::value::RawValue,
}

pub(super) async fn create(
    starter: Arc<dyn Starter>,
    hosts: reqwest::Client,
    body: Body,
    received: Instant,
) -> Response {
    let mut body = body.into_data_stream();
    let (line, rest) = match first_line(&mut body).await {
        Ok(read) => read,
        Err(error) => return (StatusCode::BAD_REQUEST, format!("{error:#}")).into_response(),
    };
    let request: CreateVm = match serde_json::from_slice(&line) {
        Ok(request) => request,
        Err(error) => return (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    };
    if let Err(error) = super::valid_name(&request.name) {
        return (StatusCode::BAD_REQUEST, error.to_string()).into_response();
    }
    let name = request.name.clone();
    let starting = starter.clone();
    // A caller that gives up must not cancel a start halfway: its cell and memory would be lost.
    let assigned = rest.is_some();
    let started = tokio::spawn(async move { starting.start(request, received, assigned).await });
    let Some(rest) = rest else {
        return match joined(started.await) {
            Ok(spare) => Json(spare).into_response(),
            Err(error) => refused(error),
        };
    };
    let assignment = tokio::spawn(tokio::time::timeout(
        ASSIGNMENT_WAIT,
        read_assignment(rest, body),
    ));
    let spare = match joined(started.await) {
        Ok(spare) => spare,
        Err(error) => return refused(error),
    };
    let assignment = match assignment.await {
        Ok(Ok(Ok(assignment))) => assignment,
        _ => {
            starter.retire(&name).await;
            return (StatusCode::BAD_REQUEST, "assignment not received").into_response();
        }
    };
    starter.assigned(&name, &assignment);
    let answer = deliver(&hosts, &spare, assignment).await;
    if answer.status() != StatusCode::OK {
        starter.retire(&name).await;
    }
    answer
}

fn joined(
    started: Result<Result<SpareHandle, CreateError>, tokio::task::JoinError>,
) -> Result<SpareHandle, CreateError> {
    started.unwrap_or_else(|error| Err(CreateError::Failed(error.into())))
}

pub(super) fn refused(error: CreateError) -> Response {
    let status = match &error {
        CreateError::Exists => StatusCode::CONFLICT,
        CreateError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        CreateError::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    if let CreateError::Failed(_) = &error {
        tracing::warn!(event = "firecracker_vm_start_failed", error = %error,
            "Firecracker VM did not start");
    }
    (status, error.to_string()).into_response()
}

/// The VM's line, and what followed its newline; `None` when the body was the VM alone.
async fn first_line(
    body: &mut (impl Stream<Item = Result<Bytes, axum::Error>> + Unpin),
) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
    let mut line = Vec::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk.context("read the create request")?;
        match chunk.iter().position(|byte| *byte == b'\n') {
            Some(end) => {
                line.extend_from_slice(&chunk[..end]);
                return Ok((line, Some(chunk[end + 1..].to_vec())));
            }
            None => line.extend_from_slice(&chunk),
        }
        ensure!(line.len() <= MAX_CREATE_BYTES, "create request too large");
    }
    Ok((line, None))
}

async fn read_assignment(
    mut assignment: Vec<u8>,
    mut body: impl Stream<Item = Result<Bytes, axum::Error>> + Unpin,
) -> Result<AssignmentRequest> {
    while let Some(chunk) = body.next().await {
        assignment.extend_from_slice(&chunk.context("read the assignment")?);
    }
    if assignment.is_empty() {
        bail!("assignment abandoned");
    }
    Ok(serde_json::from_slice(&assignment)?)
}

/// Hands `assignment` to the host and answers with what it said.
async fn deliver(
    hosts: &reqwest::Client,
    spare: &SpareHandle,
    mut assignment: AssignmentRequest,
) -> Response {
    assignment
        .environment
        .insert("DURABLE_ACTORS_HOST_ROUTE".into(), spare.route.clone());
    let mut request = hosts
        .post(format!("{}/assign", spare.control_route))
        .bearer_auth(&spare.control_token)
        .json(&assignment);
    // An operation's call runs inside the assignment, which the host ends at the call's time limit.
    if assignment.operation.is_none() {
        request = request.timeout(ASSIGNMENT_TIMEOUT);
    }
    drop(assignment);
    let response = match request.send().await {
        Ok(response) => response,
        Err(error) if error.is_connect() => {
            tracing::warn!(event = "firecracker_host_unreachable", error = %error,
                "host not reached with its assignment");
            return (StatusCode::INTERNAL_SERVER_ERROR, "host unreachable").into_response();
        }
        Err(_) => return outcome(StatusCode::BAD_GATEWAY, "unknown", Bytes::new()),
    };
    let status = response.status();
    if !status.is_success() {
        let reason = bounded_body(response).await.unwrap_or_default();
        return outcome(status, "host", reason);
    }
    match answer(spare, response).await {
        Ok(answer) => answer,
        Err(_) => outcome(StatusCode::BAD_GATEWAY, "unknown", Bytes::new()),
    }
}

async fn answer(spare: &SpareHandle, response: reqwest::Response) -> Result<Response> {
    let host = String::from_utf8(response.bytes().await?.into())?;
    let host = serde_json::value::RawValue::from_string(host)?;
    Ok(Json(Assigned { spare, host: &host }).into_response())
}

async fn bounded_body(mut response: reqwest::Response) -> Option<Bytes> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        body.extend_from_slice(&chunk);
        if body.len() > MAX_DECLINE_BYTES {
            return None;
        }
    }
    Some(body.into())
}

fn outcome(status: StatusCode, outcome: &'static str, body: Bytes) -> Response {
    (status, [(OUTCOME, outcome)], body).into_response()
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/assigning.rs"]
mod tests;
