use relay_core::Database;
use serde_json::{Value, json};

pub(crate) fn capabilities() -> Result<Value, serde_json::Error> {
    #[cfg(feature = "durable-jobs")]
    let limits = serde_json::to_value(relay_core::durable_jobs::capabilities())?;
    #[cfg(not(feature = "durable-jobs"))]
    let limits = Value::Null;
    Ok(json!({
        "durable_jobs": cfg!(feature = "durable-jobs"),
        "durable_workflows": cfg!(feature = "durable-workflows"),
        "workflow_runtime": cfg!(feature = "workflow-runtime"),
        "agent_task_checkpoints": cfg!(feature = "agent-task-checkpoints"),
        "agent_inbox": cfg!(feature = "agent-inbox"),
        "limits": limits,
    }))
}

#[cfg(feature = "durable-jobs")]
pub(crate) async fn run(
    database: &Database,
    collection: String,
) -> Result<Value, Box<dyn std::error::Error>> {
    use std::io::{Read, stdin};
    const LIMIT: usize = relay_core::durable_jobs::MAX_BATCH_REQUEST_BYTES;
    let key = std::env::var("RELAYDB_API_KEY")?;
    let mut bytes = Vec::new();
    stdin()
        .lock()
        .take(LIMIT as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > LIMIT {
        return Err("durable job request exceeds 40 KiB".into());
    }
    let request: Value = serde_json::from_slice(&bytes)?;
    if !cfg!(feature = "agent-task-checkpoints")
        && request.get("op").and_then(Value::as_str) == Some("task_checkpoint")
    {
        return Err(crate::agent_cli::failure("UNSUPPORTED_CAPABILITY").into());
    }
    if !cfg!(feature = "agent-inbox")
        && request.get("op").and_then(Value::as_str) == Some("agent_inbox")
    {
        return Err(crate::agent_cli::failure("UNSUPPORTED_CAPABILITY").into());
    }
    let request: relay_core::durable_jobs::JobRequest = serde_json::from_value(request)?;
    if request.is_workflow() && !cfg!(feature = "durable-workflows") {
        return Err(crate::agent_cli::failure("UNSUPPORTED_CAPABILITY").into());
    }
    if matches!(
        &request,
        relay_core::durable_jobs::JobRequest::WorkflowEnqueueObserved { .. }
    ) && !cfg!(feature = "workflow-runtime")
    {
        return Err(crate::agent_cli::failure("UNSUPPORTED_CAPABILITY").into());
    }
    let tenant = database.authenticate(&key).await.map_err(report)?;
    Ok(serde_json::to_value(
        tenant
            .durable_job(collection, request)
            .await
            .map_err(report)?,
    )?)
}

#[cfg(feature = "durable-jobs")]
fn report(error: relay_core::Error) -> Box<dyn std::error::Error> {
    use relay_core::Error;
    let (status, code) = match error {
        Error::Unauthorized => (401, "UNAUTHORIZED"),
        Error::Forbidden => (403, "FORBIDDEN"),
        Error::NotFound => (404, "NOT_FOUND"),
        Error::Invalid(_) => (400, "INVALID_ARGUMENTS"),
        Error::Conflict => (409, "CONFLICT"),
        Error::IdempotencyConflict => (409, "IDEMPOTENCY_CONFLICT"),
        Error::VersionConflict => (409, "VERSION_CONFLICT"),
        Error::Overloaded | Error::GraphOverload(_) => (429, "OVERLOADED"),
        Error::DeadlineExceeded => (504, "DEADLINE_EXCEEDED"),
        Error::WriteOutcomeUnknown => (504, "WRITE_OUTCOME_UNKNOWN"),
        Error::StorageFull => (507, "STORAGE_FULL"),
        other => return Box::new(other),
    };
    Box::new(relay_client::agent::ApiError {
        status,
        code: code.into(),
    })
}

#[cfg(not(feature = "durable-jobs"))]
pub(crate) async fn run(
    _database: &Database,
    _collection: String,
) -> Result<Value, Box<dyn std::error::Error>> {
    Err(crate::agent_cli::failure("UNSUPPORTED_CAPABILITY").into())
}
