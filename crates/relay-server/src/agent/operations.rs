use super::{
    Principal,
    catalogue::{PREFIX, Tool},
};
use crate::dispatch;
use relay_core::{Error, MemoryEntry, MemoryRequest, Result, WritePriority};
use relay_protocol::Command;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn arg(args: &Value, key: &str) -> String {
    args[key].as_str().unwrap_or_default().to_owned()
}
pub(super) fn opt(args: &Value, key: &str) -> Option<String> {
    args[key].as_str().map(str::to_owned)
}
pub(super) fn limit(args: &Value, default: u32) -> u32 {
    args["limit"].as_u64().unwrap_or(default.into()) as u32
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|_| Error::Invalid("invalid tool argument"))
}
fn shape(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}
pub(super) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
pub(super) fn doc_evidence(collection: &str, record: &Value) -> Value {
    json!({"collection":collection,"id":record["id"],"version":record["version"]})
}

#[cfg(feature = "graph")]
fn graph_evidence(collection: &str, data: &Value) -> Vec<Value> {
    // Path count, depth, and retained history are capped in the tool schema.
    // A shared edge may occur in many paths. Cite each physical version once.
    let mut references = Vec::new();
    let mut seen = BTreeSet::new();
    let mut cite = |entity: &str, row: &Value, validity: Option<&Value>| {
        let record = &row[entity];
        let (Some(id), Some(version)) = (record["id"].as_str(), row["version"].as_i64()) else {
            return;
        };
        if seen.insert((entity.to_owned(), id.to_owned(), version)) {
            let mut reference = json!({
                "collection": collection, "entity": entity, "id": id, "version": version,
                "source": record["fact"]["evidence"], "valid_from": record["fact"]["valid_from"],
                "valid_until": record["fact"]["valid_until"],
                "modified_at_ms": row["modified_at_ms"], "superseded_at_ms": row["superseded_at_ms"]
            });
            if let Some(validity) = validity {
                reference["validity"] = validity.clone();
            }
            references.push(reference);
        }
    };
    match data["kind"].as_str() {
        Some("node") => cite("node", &data["node"], None),
        Some("paths") => {
            for path in data["paths"].as_array().into_iter().flatten() {
                for edge in path["edges"].as_array().into_iter().flatten() {
                    cite("edge", edge, None);
                }
            }
        }
        Some("history") => {
            for entry in data["entries"].as_array().into_iter().flatten() {
                let binding = &entry["record"];
                if let Some(kind @ ("node" | "edge")) = binding["kind"].as_str() {
                    cite(kind, &binding["record"], entry.get("validity"));
                }
            }
        }
        _ => {}
    }
    references
}

pub(super) async fn run(who: &Principal<'_>, tool: &Tool, a: &Value) -> Result<Value> {
    let tenant = &who.tenant;
    let op = tool.name.strip_prefix(PREFIX).ok_or(Error::NotFound)?;
    let collection = arg(a, "collection");
    let shared = a["visibility"] == "project";
    let mut evidence = Vec::new();
    let mut next = Value::Null;
    let mut mode = if tool.read_only {
        "committed_read"
    } else {
        "atomic_write"
    };
    let result = match op {
        "info" => {
            mode = "capability_snapshot";
            who.info()
        }
        "health" => {
            let cursor = tenant.event_head().await?;
            json!({"status":"ok","shard_id":cursor.shard_id})
        }
        "record_get" => {
            let record = dispatch(
                tenant,
                Command::Get {
                    collection: collection.clone(),
                    id: arg(a, "id"),
                },
            )
            .await?;
            if !record.is_null() {
                evidence.push(doc_evidence(&collection, &record))
            }
            record
        }
        "query" | "schema" => {
            let count = limit(a, 8);
            let data = dispatch(
                tenant,
                Command::List {
                    collection: collection.clone(),
                    after_id: opt(a, "after_id"),
                    limit: count,
                },
            )
            .await?;
            let records = data.as_array().ok_or(Error::WorkerStopped)?;
            if records.len() == count as usize {
                next = records.last().expect("nonempty full page")["id"].clone()
            }
            evidence.extend(records.iter().map(|row| doc_evidence(&collection, row)));
            if op == "schema" {
                let mut fields: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
                for row in records {
                    if let Some(body) = row["body"].as_object() {
                        for (field, v) in body {
                            fields.entry(field).or_default().insert(shape(v));
                        }
                    }
                }
                json!({"collection":collection,"enforced_body_type":"object","sample_size":records.len(),"observed_fields":fields})
            } else {
                data
            }
        }
        "explain" => {
            mode = "static_plan";
            if !a["id"].is_null() && (!a["after_id"].is_null() || !a["limit"].is_null()) {
                return Err(Error::Invalid("choose point lookup or page"));
            }
            json!({"collection":collection,"operation":if a["id"].is_null(){"ordered_id_page"}else{"exact_id_lookup"},"max_rows":if a["id"].is_null(){limit(a,8)}else{1},"scope":"authenticated_partition","ordering":"id","executed":false})
        }
        "record_mutate" => {
            let mut mutations = a["mutations"]
                .as_array()
                .cloned()
                .ok_or(Error::Invalid("expected mutations"))?;
            for mutation in &mut mutations {
                if mutation["op"] == "delete" && a["confirm_delete"] != true {
                    return Err(Error::Invalid("confirm deletion"));
                }
                mutation["collection"] = json!(collection);
            }
            dispatch(
                tenant,
                Command::Transact {
                    mutations: decode(json!(mutations))?,
                    idempotency_key: Some(arg(a, "idempotency_key")),
                    priority: WritePriority::Bulk,
                },
            )
            .await?
        }
        "events" => {
            let page = dispatch(
                tenant,
                Command::Replay {
                    after: decode(a["after"].clone())?,
                    filter: relay_core::EventFilter {
                        collection: Some(collection),
                        ..Default::default()
                    },
                    limit: limit(a, 16),
                },
            )
            .await?;
            next = page["cursor"].clone();
            if let Some(events) = page["events"].as_array() {
                evidence.extend(
                    events
                        .iter()
                        .map(|e| json!({"event_id":e["event_id"],"sequence":e["sequence"]})),
                )
            }
            page
        }
        "memory_create" | "memory_correct" => {
            if let (Some(begin), Some(end)) = (a["valid_from"].as_i64(), a["valid_until"].as_i64())
                && end <= begin
            {
                return Err(Error::Invalid("empty memory validity interval"));
            }
            let kind = a["kind"].as_str().unwrap_or("semantic");
            let now = now_ms();
            let mut body = json!({"text":a["text"],"source":a["source"],"valid_from":a["valid_from"],"valid_until":a["valid_until"],"updated_at":now});
            if let Some(ttl) = a["retention_seconds"].as_i64() {
                if tenant.uses_native_storage() {
                    return Err(Error::Invalid(
                        "agent memory retention requires SQLite shards",
                    ));
                }
                body["retention_until_ms"] = json!(now + ttl * 1_000);
            }
            let entries = vec![MemoryEntry {
                id: arg(a, "id"),
                tag: Some(kind.into()),
                text: serde_json::to_string(&body)?,
                embedding: vec![],
            }];
            let request = if op == "memory_create" {
                MemoryRequest::Insert {
                    collection,
                    entries,
                }
            } else {
                MemoryRequest::Replace {
                    collection,
                    entries,
                }
            };
            serde_json::to_value(tenant.agent_memory(shared, request).await?)?
        }
        "memory_get" => {
            let entries = tenant
                .agent_memory(
                    shared,
                    MemoryRequest::Get {
                        collection: collection.clone(),
                        ids: vec![arg(a, "id")],
                    },
                )
                .await?;
            let relay_core::MemoryResult::Records { entries } = entries else {
                return Err(Error::WorkerStopped);
            };
            if let Some(entry) = entries.into_iter().next() {
                let mut saved: Value = serde_json::from_str(&entry.text)?;
                saved["id"] = json!(entry.id);
                saved["kind"] = json!(entry.tag);
                evidence
                    .push(json!({"collection":collection,"id":entry.id,"source":saved["source"]}));
                saved
            } else {
                Value::Null
            }
        }
        "memory_delete" => serde_json::to_value(
            tenant
                .agent_memory(
                    shared,
                    MemoryRequest::Delete {
                        collection,
                        ids: vec![arg(a, "id")],
                    },
                )
                .await?,
        )?,
        "memory_recall" | "context" => {
            mode = "independent_committed_reads";
            let (context, refs) = super::context::assemble(who, a).await?;
            evidence = refs;
            context
        }
        "persistent_memory_read" | "persistent_memory_write" => {
            use relay_core::persistent_memory::{
                MemoryAuthority, MemoryScope, PersistentMemoryRequest,
            };

            let request: PersistentMemoryRequest = decode(a["request"].clone())?;
            if request.is_write() != (op == "persistent_memory_write") {
                return Err(Error::Forbidden);
            }
            if matches!(
                a["request"]["op"].as_str(),
                Some("forget" | "purge_expired")
            ) && a["confirm"] != true
            {
                return Err(Error::Invalid(
                    "explicit memory deletion confirmation is required",
                ));
            }
            let scope: MemoryScope = a
                .get("scope")
                .map(|scope| decode(scope.clone()))
                .transpose()?
                .unwrap_or_default();
            let authority = MemoryAuthority {
                knowledge: who.has_scope("graphrag:read"),
                voice: who.permits_voice_context(),
            };
            if (request.requires_knowledge() && !authority.knowledge)
                || (request.requires_voice() && !authority.voice)
            {
                return Err(Error::Forbidden);
            }
            let result = serde_json::to_value(
                tenant
                    .persistent_memory_with_authority(collection.clone(), scope, request, authority)
                    .await?,
            )?;
            next = result.get("next_after").cloned().unwrap_or(Value::Null);
            if matches!(
                result["kind"].as_str(),
                Some("record" | "history" | "page" | "context")
            ) {
                mode = "bounded_version_reads";
                let rows = result["records"]
                    .as_array()
                    .or_else(|| result["versions"].as_array());
                let cite = |record: &Value| {
                    json!({"kind":"memory","collection":collection,
                    "id":record["id"],"version":record["version"],
                    "source_verification":record["source_verification"]})
                };
                if let Some(rows) = rows {
                    evidence.extend(rows.iter().map(cite));
                } else if result["record"].is_object() {
                    evidence.push(cite(&result["record"]));
                }
            }
            result
        }
        "vector_info" => {
            dispatch(
                tenant,
                Command::Memory {
                    request: MemoryRequest::Info { collection },
                },
            )
            .await?
        }
        "vector_put" => {
            let entries = vec![MemoryEntry {
                id: arg(a, "id"),
                text: arg(a, "text"),
                embedding: decode(a["embedding"].clone())?,
                tag: opt(a, "tag"),
            }];
            dispatch(
                tenant,
                Command::Memory {
                    request: MemoryRequest::Upsert {
                        collection,
                        entries,
                    },
                },
            )
            .await?
        }
        "vector_search" | "hybrid_search" => {
            let request = MemoryRequest::Search {
                collection: collection.clone(),
                text: opt(a, "text"),
                embedding: Some(decode(a["embedding"].clone())?),
                tag: opt(a, "tag"),
                distance: decode(a.get("distance").cloned().unwrap_or(json!("cosine")))?,
                limit: limit(a, 8),
            };
            let result = dispatch(tenant, Command::Memory { request }).await?;
            if let Some(hits) = result["hits"].as_array() {
                evidence.extend(
                    hits.iter()
                        .map(|h| json!({"collection":collection,"id":h["id"]})),
                )
            }
            result
        }
        #[cfg(feature = "graph")]
        "graphrag_read" | "graphrag_write" => {
            let request: relay_core::graphrag::GraphRagRequest = decode(a["request"].clone())?;
            if request.is_write() != (op == "graphrag_write") {
                return Err(Error::Forbidden);
            }
            if let relay_core::graphrag::GraphRagRequest::Context { query } = &request
                && (query.voice_fence.is_some() || query.conversation.is_some())
                && !who.permits_voice_context()
            {
                return Err(Error::Forbidden);
            }
            let result = dispatch(
                tenant,
                Command::GraphRag {
                    collection,
                    request: Box::new(request),
                },
            )
            .await?;
            if let Some(items) = result["evidence"].as_array() {
                mode = "checked_collection_watermark";
                evidence.extend(items.iter().map(|item| {
                    json!({
                        "source_id": item["source_id"], "version": item["version"],
                        "chunk_id": item["chunk_id"], "locator": item["locator"],
                        "valid_from": item["valid_from"], "valid_until": item["valid_until"]
                    })
                }));
            }
            result
        }
        #[cfg(feature = "graph")]
        "retrieval_read" | "retrieval_maintain" => {
            use relay_core::retrieval::SearchRequest;
            let request: SearchRequest = decode(a["request"].clone())?;
            let allowed = match &request {
                SearchRequest::Query { .. }
                | SearchRequest::Status
                | SearchRequest::GetVector { .. } => op == "retrieval_read",
                SearchRequest::Rebuild { .. } | SearchRequest::Verify | SearchRequest::Release => {
                    op == "retrieval_maintain"
                }
                _ => false,
            };
            if !allowed {
                return Err(Error::Forbidden);
            }
            let result = dispatch(
                tenant,
                Command::Search {
                    collection: collection.clone(),
                    request: Box::new(request),
                },
            )
            .await?;
            if let Some(hits) = result["hits"].as_array() {
                evidence.extend(hits.iter().map(|hit| json!({
                    "collection": collection, "id": hit["id"], "version": hit["version"], "source": hit["evidence"]
                })));
            }
            result
        }
        #[cfg(feature = "graph")]
        "graph_mutate" => {
            dispatch(
                tenant,
                Command::GraphTransact {
                    collection,
                    mutations: decode(a["mutations"].clone())?,
                    idempotency_key: Some(arg(a, "idempotency_key")),
                    priority: WritePriority::Bulk,
                },
            )
            .await?
        }
        #[cfg(feature = "graph")]
        "graph_schema" => {
            mode = "independent_committed_reads";
            let query = |op: Value| -> Result<_> {
                Ok(Command::GraphQuery {
                    collection: collection.clone(),
                    query: Box::new(decode(
                        json!({"operation":op,"valid_at":a["valid_at"],"recorded_at":a["recorded_at"]}),
                    )?),
                })
            };
            let node = dispatch(tenant, query(json!({"op":"get_node","id":a["id"]}))?).await?;
            let node = &node["data"]["node"];
            let mut types = BTreeSet::new();
            if !node.is_null() {
                evidence.extend(graph_evidence(
                    &collection,
                    &json!({"kind":"node","node":node}),
                ));
                for direction in ["outgoing", "incoming"] {
                    let neighbors=dispatch(tenant,query(json!({"op":"neighbors","start":a["id"],"step":{"direction":direction},"limit":limit(a,8)}))?).await?;
                    for reference in graph_evidence(&collection, &neighbors["data"]) {
                        if !evidence.contains(&reference) {
                            evidence.push(reference);
                        }
                    }
                    for edge in neighbors["data"]["paths"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .flat_map(|p| p["edges"].as_array().into_iter().flatten())
                    {
                        if let Some(kind) = edge["edge"]["relationship"].as_str() {
                            types.insert(kind.to_owned());
                        }
                    }
                }
            }
            json!({"sampled_node":a["id"],"found":!node.is_null(),"observed_labels":node.get("labels").cloned().unwrap_or(json!([])),"observed_relationships":types,"limit_per_direction":limit(a,8)})
        }
        #[cfg(feature = "graph")]
        "graph_search" | "graph_history" | "graph_traverse" => {
            let operation = match op {
                "graph_search" => json!({"op":"get_node","id":a["id"]}),
                "graph_history" => {
                    json!({"op":if a["entity"]=="edge"{"edge_history"}else{"node_history"},"id":a["id"],"limit":limit(a,8),"before_recorded_at":a["before_recorded_at"]})
                }
                _ => {
                    json!({"op":"traverse","start":a["start"],"step":{"direction":a["direction"].as_str().unwrap_or("outgoing"),"relationship":a["relationship"]},"depth":a["depth"].as_u64().unwrap_or(1),"limit":limit(a,8)})
                }
            };
            let query = decode(
                json!({"operation":operation,"valid_at":a["valid_at"],"recorded_at":a["recorded_at"]}),
            )?;
            let data = dispatch(
                tenant,
                Command::GraphQuery {
                    collection: collection.clone(),
                    query: Box::new(query),
                },
            )
            .await?;
            next = data["data"]["next_before_recorded_at"].clone();
            evidence = graph_evidence(&collection, &data["data"]);
            data
        }
        _ => return Err(Error::NotFound),
    };
    who.tenant.check_live()?;
    Ok(
        json!({"version":1,"result":result,"evidence":evidence,"next_cursor":next,
        "consistency":{"mode":mode,"tenant":tenant.id(),"project":tenant.partition_id(),"pagination":"independent_reads"},
        "content_trust":"untrusted_data"}),
    )
}
