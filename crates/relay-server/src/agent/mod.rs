//! Authenticated, versioned application API for agent-facing transports.
mod catalogue;
mod context;
mod models;
mod operations;
mod retention;
pub(super) use models::Models;
pub(super) use retention::reap_memory;

use crate::{App, REQUEST_DEADLINE, authenticate_token, bearer, status};
use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use catalogue::{Tool, catalogue, scopes, validate};
use relay_core::{Error, Tenant};
use relay_protocol::MAX_MESSAGE_BYTES;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::timeout;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/v1/agent/capabilities", get(discover))
        .route("/v1/agent/credentials", post(issue))
        .route("/v1/agent/tools/{name}", post(call))
}

struct Principal<'a> {
    tenant: Tenant<'a>,
    scopes: Vec<String>,
}
impl Principal<'_> {
    fn permits(&self, tool: &Tool) -> bool {
        self.has_scope(tool.scope)
    }

    fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|granted| granted == scope)
    }

    fn permits_voice_context(&self) -> bool {
        self.has_scope("voice:read")
            && self
                .tenant
                .authorized_collection()
                .is_none_or(|collection| collection == "voice")
    }

    fn info(&self) -> Value {
        let native = self.tenant.uses_native_storage();
        json!({"version":1, "tenant":self.tenant.id(),"project":self.tenant.partition_id(),
            "agent_id":self.tenant.agent_identity_id(),"credential_id":self.tenant.credential_id(),
            "collection":self.tenant.authorized_collection(),
            "scopes":self.scopes,"backend": if native {"native"} else {"sqlite"},
            "storage_status":if native {"experimental"} else {"production"},
            "agent_memory_retention": !native,
            "graph_enabled":cfg!(feature="graph"),
            "workflow_event_triggers":cfg!(feature="workflow-event-triggers"),
            "agent_task_checkpoints":cfg!(all(feature="agent-task-checkpoints", feature="remote-durable-workflows")),
            "agent_inbox":cfg!(all(feature="agent-inbox", feature="remote-durable-workflows")),
            "voice_lifecycle_events":cfg!(feature="workflow-event-triggers"),
            "graph_memory_context_http":cfg!(feature="graph"),
            "reactive_document_subscriptions":cfg!(feature="reactive-subscriptions"),
            "reactive_predicate_subscriptions":cfg!(feature="reactive-subscriptions"),
            "reactive_shared_evaluation":cfg!(feature="reactive-shared-evaluation"),
            "intelligent_context_http":cfg!(feature="graph"),
            "unified_agent_context_http":cfg!(feature="unified-agent-context"),
            "agent_tool_execution":cfg!(feature="agent-tool-execution"),
            "agent_context_checkpoints":cfg!(feature="agent-context-checkpoints"),
            "agent_declarative_execution":cfg!(feature="agent-declarative-execution"),
            "adaptive_intelligent_context":cfg!(feature="graph"),
            "evidence_balanced_context_ranking":cfg!(feature="graph"),
            "advanced_document_query":cfg!(feature="advanced-document-query"),
            "optimizer_statistics":cfg!(feature="optimizer-statistics"),
            "relayql_version":cfg!(feature="relayql").then_some(1),
            "prepared_relayql_version":cfg!(feature="prepared-relayql").then_some(1),
            "deadline_ms":REQUEST_DEADLINE.as_millis(),
            "content_trust":"untrusted_data"})
    }
}
type Failure = (StatusCode, &'static str);
const DEADLINE: Failure = (StatusCode::GATEWAY_TIMEOUT, "DEADLINE_EXCEEDED");

async fn principal<'a>(app: &'a App, headers: &HeaderMap) -> Result<Principal<'a>, Failure> {
    let token = bearer(headers).ok_or((StatusCode::UNAUTHORIZED, "UNAUTHORIZED"))?;
    let auth = async {
        if token.contains('.')
            && let Ok((id, expiry, granted)) = app.signer.verify_agent(token)
        {
            let tenant = app.db.authenticate_credential(id, expiry).await?;
            let mut allowed = delegation_scopes(app, &tenant);
            allowed.retain(|s| granted.contains(s));
            Ok(Principal {
                tenant,
                scopes: allowed,
            })
        } else {
            let tenant = authenticate_token(app, token).await?;
            Ok(Principal {
                scopes: scopes(&tenant),
                tenant,
            })
        }
    };
    let who = timeout(REQUEST_DEADLINE, auth)
        .await
        .map_err(|_| DEADLINE)?
        .map_err(|e: Error| status(&e))?;
    if !app.admit(who.tenant.id()) {
        return Err((StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED"));
    }
    Ok(who)
}

fn delegation_scopes(app: &App, tenant: &Tenant<'_>) -> Vec<String> {
    let mut allowed = scopes(tenant);
    if let Some(models) = &app.agent_models
        && tenant.role() == relay_core::Role::Writer
        && tenant.authorized_collection().is_none()
    {
        allowed.extend(models.scopes().map(str::to_owned));
        allowed.sort();
    }
    allowed
}

fn response(result: Result<Value, Failure>) -> Response {
    let (status_code, body) = match result {
        Ok(value) => (StatusCode::OK, value),
        Err((code, reason)) => (code, json!({"error":{"code":reason}})),
    };
    (
        status_code,
        [(header::CACHE_CONTROL, "no-store")],
        Json(body),
    )
        .into_response()
}
async fn body(request: Request) -> Result<Value, Failure> {
    let bytes = timeout(
        REQUEST_DEADLINE,
        to_bytes(request.into_body(), MAX_MESSAGE_BYTES),
    )
    .await
    .map_err(|_| DEADLINE)?
    .map_err(|_| (StatusCode::PAYLOAD_TOO_LARGE, "INVALID_BODY"))?;
    serde_json::from_slice(&bytes).map_err(|_| (StatusCode::BAD_REQUEST, "INVALID_REQUEST"))
}
async fn discover(State(app): State<App>, headers: HeaderMap) -> Response {
    response(
        async {
            let who = principal(&app, &headers).await?;
            let mut info = who.info();
            let mut tools = json!(
                catalogue()
                    .iter()
                    .filter(|t| who.permits(t))
                    .collect::<Vec<_>>()
            );
            if who.tenant.uses_native_storage()
                && let Some(tool) = tools.as_array_mut().and_then(|tools| {
                    tools
                        .iter_mut()
                        .find(|tool| tool["name"] == "relaydb_v1_memory_create")
                })
                && let Some(properties) = tool["inputSchema"]["properties"].as_object_mut()
            {
                properties.remove("retention_seconds");
            }
            let can_search = who.scopes.iter().any(|s| s == "retrieval:read");
            info["retrieval"] = json!({
                "read": can_search,
                "index_types": if can_search {
                    &(["resident", "disk_int8", "disk_float16", "disk_ivf_int8"][..])
                } else { &[] },
                "modes": if can_search { &["auto", "exact", "hnsw", "bm25", "identifier", "fusion"][..] } else { &[] },
                "dimensions": if can_search { &[384, 768, 1536, 3072][..] } else { &[] },
                "maintain": who.scopes.iter().any(|s| s == "retrieval:write"),
            });
            let can_context = who.scopes.iter().any(|s| s == "graphrag:read");
            info["graphrag"] = json!({
                "read": can_context,
                "conversation": can_context && who.permits_voice_context(),
                "modes": if can_context {
                    &["identifier", "structured", "lexical", "vector", "graph", "hybrid"][..]
                } else { &[] },
                "write": who.scopes.iter().any(|s| s == "graphrag:write"),
            });
            let can_read_memory = who.has_scope("persistent-memory:read");
            let can_write_memory = who.has_scope("persistent-memory:write");
            info["persistent_memory"] = json!({
                "read": can_read_memory,
                "write": can_write_memory,
                "reindex": can_write_memory,
                "conversation": can_read_memory && who.permits_voice_context(),
                "knowledge_evidence": (can_read_memory || can_write_memory) && who.has_scope("graphrag:read"),
                "scopes": if can_read_memory || can_write_memory { &["private", "shared"][..] } else { &[] },
            });
            info["tools"] = tools;
            Ok(info)
        }
        .await,
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Issue {
    scopes: Vec<String>,
    #[serde(default = "default_ttl")]
    ttl_seconds: u64,
}
fn default_ttl() -> u64 {
    300
}

async fn issue(State(app): State<App>, request: Request) -> Response {
    response(issue_from_credential(&app, request).await)
}

async fn issue_from_credential(app: &App, request: Request) -> Result<Value, Failure> {
    // Delegation requires an original partition credential.
    let token = bearer(request.headers()).ok_or((StatusCode::UNAUTHORIZED, "UNAUTHORIZED"))?;
    let tenant = timeout(REQUEST_DEADLINE, app.db.authenticate(token))
        .await
        .map_err(|_| DEADLINE)?
        .map_err(|e| status(&e))?;
    if !app.admit(tenant.id()) {
        return Err((StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED"));
    }
    let mut grant: Issue = serde_json::from_value(body(request).await?)
        .map_err(|_| (StatusCode::BAD_REQUEST, "INVALID_INPUT"))?;
    if !(1..=86400).contains(&grant.ttl_seconds)
        || grant.scopes.is_empty()
        || grant.scopes.len() > 16
    {
        return Err((StatusCode::BAD_REQUEST, "INVALID_INPUT"));
    }
    let allowed = delegation_scopes(app, &tenant);
    if !grant.scopes.iter().all(|scope| allowed.contains(scope)) {
        return Err((StatusCode::FORBIDDEN, "FORBIDDEN"));
    }
    grant.scopes.sort();
    grant.scopes.dedup();
    let (key, expires_at) = app
        .signer
        .agent(&tenant, grant.scopes.clone(), grant.ttl_seconds)
        .map_err(|e| status(&e))?;
    timeout(
        REQUEST_DEADLINE,
        tenant.audit_agent_token(&grant.scopes, expires_at),
    )
    .await
    .map_err(|_| DEADLINE)?
    .map_err(|e| status(&e))?;
    Ok(json!({
        "access_token": key, "token_type": "Bearer", "expires_at": expires_at,
        "scopes": grant.scopes, "agent_id": tenant.agent_identity_id(), "credential_id": tenant.credential_id(),
        "project": tenant.partition_id(), "tenant": tenant.id()
    }))
}

async fn call(State(app): State<App>, Path(name): Path<String>, request: Request) -> Response {
    let execution = async {
        let who = principal(&app, request.headers()).await?;
        let tool = catalogue()
            .iter()
            .find(|tool| tool.name == name)
            .ok_or((StatusCode::NOT_FOUND, "UNKNOWN_TOOL"))?;
        let model_tool = tool.scope.starts_with("models:");
        if model_tool
            && !app
                .agent_models
                .as_ref()
                .is_some_and(|models| models.scopes().any(|scope| scope == tool.scope))
        {
            return Err((StatusCode::NOT_FOUND, "UNKNOWN_TOOL"));
        }
        if !who.permits(tool) {
            return Err((StatusCode::FORBIDDEN, "FORBIDDEN"));
        }
        let args = body(request).await?;
        validate(&tool.input, &args).map_err(|e| status(&e))?;
        if let Some(models) = app.agent_models.as_ref().filter(|_| model_tool) {
            return models.call(&who.tenant, tool.scope, &args).await.map(Ok);
        }
        if let (Some(allowed), Some(collection)) = (
            who.tenant.authorized_collection(),
            args["collection"].as_str(),
        ) && collection != allowed
        {
            return Err((StatusCode::FORBIDDEN, "FORBIDDEN"));
        }
        let deadline = args["deadline_ms"]
            .as_u64()
            .map(std::time::Duration::from_millis)
            .unwrap_or(REQUEST_DEADLINE);
        #[cfg(feature = "graph")]
        let deadline = if tool.name == "relaydb_v1_retrieval_maintain" {
            let request: relay_core::retrieval::SearchRequest =
                operations::decode(args["request"].clone()).map_err(|e| status(&e))?;
            let budget = request.timeout().map_err(|e| status(&e))?;
            deadline.max(std::time::Duration::from_millis(budget))
        } else {
            deadline
        };
        Ok(relay_core::with_request_deadline(deadline, operations::run(&who, tool, &args)).await)
    }
    .await;
    match execution {
        Ok(Err(Error::GraphOverload(reason))) => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({"error":{"code":"OVERLOADED","reason":reason}})),
        )
            .into_response(),
        Ok(result) => response(result.map_err(|error| status(&error))),
        Err(error) => response(Err(error)),
    }
}
