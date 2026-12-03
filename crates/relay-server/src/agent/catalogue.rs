//! Closed, versioned inputs shared by discovery, MCP and the HTTP dispatcher.
use relay_core::{Error, Result, Role, Tenant};
use serde::Serialize;
use serde_json::{Value, json};

pub(super) const PREFIX: &str = "relaydb_v1_";
pub(super) const READ: &[&str] = &[
    "documents:read",
    "events:read",
    "graph:read",
    #[cfg(feature = "graph")]
    "graphrag:read",
    #[cfg(feature = "graph")]
    "retrieval:read",
    "memory:read",
    "persistent-memory:read",
    "operations:read",
    "vector:read",
    "voice:read",
];
const WRITE: &[&str] = &[
    "documents:write",
    "graph:write",
    #[cfg(feature = "graph")]
    "graphrag:write",
    #[cfg(feature = "graph")]
    "retrieval:write",
    "memory:write",
    "persistent-memory:write",
    "vector:write",
];

pub(super) fn scopes(tenant: &Tenant<'_>) -> Vec<String> {
    let mut scopes: Vec<_> = READ
        .iter()
        .copied()
        .chain(
            WRITE
                .iter()
                .copied()
                .filter(|_| tenant.role() == Role::Writer),
        )
        .filter(|scope| cfg!(feature = "graph") || !scope.starts_with("graph:"))
        .map(str::to_owned)
        .collect();
    scopes.sort();
    scopes
}

#[derive(Serialize)]
pub(super) struct Tool {
    pub name: String,
    pub description: &'static str,
    pub scope: &'static str,
    #[serde(rename = "readOnly")]
    pub read_only: bool,
    #[serde(rename = "inputSchema")]
    pub input: Value,
}

fn object(properties: Value, required: &[&str]) -> Value {
    json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
}
fn name() -> Value {
    json!({"type":"string","minLength":1,"maxLength":128})
}
fn integer(min: i64, max: i64) -> Value {
    json!({"type":"integer","minimum":min,"maximum":max})
}
fn enumeration(items: &[&str]) -> Value {
    json!({"type":"string","enum":items})
}
fn array(item: Value, maximum: usize) -> Value {
    json!({"type":"array","minItems":1,"maxItems":maximum,"items":item})
}

fn request_operations(ops: &[&str]) -> Value {
    // The core deserializers validate the complete tagged request and every nested field.
    json!({"type":"object","properties":{"op":enumeration(ops)},"required":["op"],"additionalProperties":true})
}

pub(super) fn catalogue() -> &'static [Tool] {
    static TOOLS: std::sync::OnceLock<Vec<Tool>> = std::sync::OnceLock::new();
    TOOLS.get_or_init(build)
}
fn build() -> Vec<Tool> {
    let mut tools = Vec::new();
    let mut add = |key, scope: &'static str, description, props, required: &[&str]| {
        tools.push(Tool {
            name: format!("{PREFIX}{key}"),
            description,
            scope,
            read_only: !scope.ends_with(":write"),
            input: object(props, required),
        })
    };
    let time = json!({"type":"integer"});
    let truth = json!({"type":"boolean","const":true});
    let kind = enumeration(&["episodic", "semantic", "working", "procedural"]);
    let visibility = enumeration(&["private", "project"]);
    let text = json!({"type":"string","minLength":1,"maxLength":3072});
    let phrase = json!({"type":"string","minLength":1,"maxLength":256});
    let vector = array(json!({"type":"number"}), 512);
    let distance = enumeration(&["cosine", "dot", "euclidean"]);
    let provider_text = json!({"type":"string","minLength":1,"maxLength":4096});
    add(
        "embed",
        super::models::EMBED_SCOPE,
        "Send explicitly supplied text to the configured local embedding model. Returns a vector without storing it.",
        json!({"text":provider_text,"share_with_provider":truth}),
        &["text", "share_with_provider"],
    );
    add(
        "extract_memory",
        super::models::EXTRACT_SCOPE,
        "Propose source-grounded facts from explicitly supplied text using the configured local model. Review proposals before storing them.",
        json!({"text":provider_text,"source":{"type":"string","minLength":1,"maxLength":512},"share_with_provider":truth}),
        &["text", "source", "share_with_provider"],
    );
    add(
        "info",
        "operations:read",
        "Describe this authenticated database partition and supported interfaces.",
        json!({}),
        &[],
    );
    add(
        "health",
        "operations:read",
        "Check the current credential and partition reader with a bounded storage probe.",
        json!({}),
        &[],
    );
    add(
        "schema",
        "documents:read",
        "Describe the document envelope and observe top-level fields in one bounded sample page.",
        json!({"collection":name(),"after_id":name(),"limit":integer(1,8)}),
        &["collection"],
    );
    add(
        "query",
        "documents:read",
        "Read a page of committed versioned documents in ascending ID order.",
        json!({"collection":name(),"after_id":name(),"limit":integer(1,8)}),
        &["collection"],
    );
    add(
        "record_get",
        "documents:read",
        "Fetch one committed document and its version by exact ID.",
        json!({"collection":name(),"id":name()}),
        &["collection", "id"],
    );
    add(
        "explain",
        "documents:read",
        "Explain the bounded operations of an exact-ID lookup or an ID-ordered page.",
        json!({"collection":name(),"id":name(),"after_id":name(),"limit":integer(1,8)}),
        &["collection"],
    );
    let document = object(
        json!({"id":name(),"body":{"type":"object"}}),
        &["id", "body"],
    );
    let mutation = json!({"oneOf":[
        object(json!({"op":enumeration(&["insert","upsert","update"]),"document":document}),&["op","document"]),
        object(json!({"op":enumeration(&["compare_and_swap"]),"document":document,"expected_version":integer(1,i64::MAX)}),&["op","document","expected_version"]),
        object(json!({"op":enumeration(&["delete"]),"id":name()}),&["op","id"])]});
    add(
        "record_mutate",
        "documents:write",
        "Commit one atomic collection transaction. Replay the identical request and idempotency key after interruption. Deletes require confirm_delete.",
        json!({"collection":name(),"mutations":array(mutation,32),"idempotency_key":name(),"confirm_delete":truth}),
        &["collection", "mutations", "idempotency_key"],
    );
    let cursor = object(
        json!({"shard_id":integer(0,u32::MAX.into()),"generation":name(),"stream_id":name(),"sequence":integer(0,i64::MAX)}),
        &["shard_id", "generation", "stream_id", "sequence"],
    );
    add(
        "events",
        "events:read",
        "Replay committed change metadata for one collection. Resume using its returned cursor.",
        json!({"collection":name(),"after":cursor,"limit":integer(1,64)}),
        &["collection"],
    );
    for (key, desc) in [
        (
            "memory_create",
            "Insert an explicit memory with provenance, optional half-open validity and an optional SQLite retention deadline.",
        ),
        (
            "memory_correct",
            "Replace an existing memory and its provenance, validity and kind while preserving its retention deadline.",
        ),
    ] {
        let mut properties = json!({"collection":name(),"visibility":visibility,"kind":kind,"id":name(),"text":text,"source":{"type":"string","minLength":1,"maxLength":512},"valid_from":time,"valid_until":time});
        if key == "memory_create" {
            properties["retention_seconds"] = integer(1, 31_536_000);
        }
        add(
            key,
            "memory:write",
            desc,
            properties,
            &["collection", "id", "text", "source"],
        );
    }
    add(
        "memory_get",
        "memory:read",
        "Inspect one stored memory by exact ID, including its validity and provenance, to reconcile writes.",
        json!({"collection":name(),"id":name(),"visibility":visibility}),
        &["collection", "id"],
    );
    add(
        "memory_delete",
        "memory:write",
        "Remove a memory from the selected namespace and its search index. Explicit confirmation is required.",
        json!({"collection":name(),"id":name(),"visibility":visibility,"confirm":truth}),
        &["collection", "id", "confirm"],
    );
    let mut recall = json!({"collection":name(),"visibility":visibility,"kind":kind,"text":phrase,"limit":integer(1,16),"valid_at":time});
    add(
        "memory_recall",
        "memory:read",
        "Find valid memories in a bounded full-text phrase candidate set with evidence.",
        recall.clone(),
        &["collection", "text"],
    );
    add(
        "persistent_memory_read",
        "persistent-memory:read",
        "Inspect authorized persistent memory, read temporal history or recall evidence under bounded context limits.",
        json!({"collection":name(), "scope":enumeration(&["private","shared"]),
            "request":request_operations(&["inspect","history","list","recall"])}),
        &["collection", "request"],
    );
    add(
        "persistent_memory_write",
        "persistent-memory:write",
        "Maintain authorized memory using stable mutation IDs. Reindex older memory in bounded pages. Confirm forgetting and expiry cleanup explicitly.",
        json!({"collection":name(), "scope":enumeration(&["private","shared"]), "confirm":truth,
            "request":request_operations(&["remember","correct","supersede","forget","purge_expired","reindex"])}),
        &["collection", "request"],
    );
    recall["budget_bytes"] = integer(16, 65536);
    recall["deadline_ms"] = integer(1, 3000);
    recall["selection_policy"] = enumeration(&["source_order", "balanced"]);
    recall["max_per_strategy"] = integer(1, 16);
    recall["document_ids"] = array(name(), 8);
    recall["embedding"] = vector.clone();
    recall["session_id"] = name();
    #[cfg(feature = "graph")]
    {
        recall["customer_id"] = name();
        recall["graph_start"] = name();
        recall["relationship"] = name();
    }
    add(
        "context",
        "memory:read",
        "Assemble only requested sources. Each source requires its own read scope. Balanced selection interleaves ranked candidates across strategies.",
        recall,
        &["collection"],
    );
    add(
        "vector_info",
        "vector:read",
        "Describe observed record count and dimensions in one vector collection.",
        json!({"collection":name()}),
        &["collection"],
    );
    add(
        "vector_put",
        "vector:write",
        "Persist a supplied embedding and searchable text under a stable ID in the existing vector-memory collection.",
        json!({"collection":name(),"id":name(),"text":text,"embedding":vector,"tag":name()}),
        &["collection", "id", "text", "embedding"],
    );
    let mut search = json!({"collection":name(),"embedding":vector,"tag":name(),"distance":distance,"limit":integer(1,16)});
    add(
        "vector_search",
        "vector:read",
        "Rank stored embeddings by exact similarity with an optional tag.",
        search.clone(),
        &["collection", "embedding"],
    );
    search["text"] = phrase;
    add(
        "hybrid_search",
        "vector:read",
        "Rank records using a supplied vector and a full-text phrase using the runtime rank fusion.",
        search,
        &["collection", "embedding", "text"],
    );
    #[cfg(feature = "graph")]
    {
        add(
            "graphrag_read",
            "graphrag:read",
            "Read source status or assemble bounded context with attributed quotations, paths, validity and completeness. Context requests require a typed query.",
            json!({"collection":name(),"request":request_operations(&["status","context"])}),
            &["collection", "request"],
        );
        add(
            "graphrag_write",
            "graphrag:write",
            "Configure a knowledge collection or run one ingestion, correction or deletion step. Resume with the same source, version and job identifiers and unchanged staged content.",
            json!({"collection":name(),"request":request_operations(&["configure","begin","stage","publish","cancel","delete"])}),
            &["collection", "request"],
        );
        add(
            "retrieval_read",
            "retrieval:read",
            "Query a declared retrieval collection, read one vector, or check index readiness. Query responses include the chosen plan and completeness.",
            json!({"collection":name(),"request":request_operations(&["query","get_vector","status"])}),
            &["collection", "request"],
        );
        add(
            "retrieval_maintain",
            "retrieval:write",
            "Rebuild, verify, or release the derived index for an authorized collection. The request bounds maintenance time.",
            json!({"collection":name(),"request":request_operations(&["rebuild","verify","release"])}),
            &["collection", "request"],
        );
        let base = json!({"collection":name(),"id":name(),"valid_at":time,"recorded_at":time});
        add(
            "graph_search",
            "graph:read",
            "Look up a graph node at a valid time and optional recorded time.",
            base.clone(),
            &["collection", "id", "valid_at"],
        );
        let mut sample = base.clone();
        sample["limit"] = integer(1, 16);
        add(
            "graph_schema",
            "graph:read",
            "Observe one node’s labels and the relationship types of up to 16 incoming and outgoing neighbors at the selected time.",
            sample,
            &["collection", "id", "valid_at"],
        );
        let mut history = base;
        history["entity"] = enumeration(&["node", "edge"]);
        history["limit"] = integer(1, 16);
        history["before_recorded_at"] = time.clone();
        add(
            "graph_history",
            "graph:read",
            "Read retained node or edge history with evidence and an exclusive recorded-time cursor.",
            history,
            &["collection", "id", "entity", "valid_at"],
        );
        add(
            "graph_traverse",
            "graph:read",
            "Traverse relationships from one node within declared depth, breadth and time bounds.",
            json!({"collection":name(),"start":name(),"valid_at":time,"recorded_at":time,"direction":enumeration(&["incoming","outgoing"]),"relationship":name(),"depth":integer(1,4),"limit":integer(1,32)}),
            &["collection", "start", "valid_at"],
        );
        let fact = object(
            json!({"valid_from":time,"valid_until":{"type":["integer","null"]},"evidence":{"type":"string","minLength":1,"maxLength":1024},"inferred":{"type":"boolean"}}),
            &["valid_from", "evidence", "inferred"],
        );
        let node = object(
            json!({"id":name(),"properties":{"type":"object"},"fact":fact}),
            &["id", "properties", "fact"],
        );
        let edge = object(
            json!({"id":name(),"from":name(),"to":name(),"relationship":name(),"fact":fact}),
            &["id", "from", "to", "relationship", "fact"],
        );
        let put_node = object(
            json!({"node":node,"labels":{"type":"array","maxItems":32,"items":name()}}),
            &["node", "labels"],
        );
        let put_edge = object(
            json!({"edge":edge,"properties":{"type":"object"},"confidence":{"type":["number","null"],"minimum":0,"maximum":1}}),
            &["edge", "properties"],
        );
        let mutations = json!({"oneOf":[object(json!({"op":enumeration(&["put_node"]),"value":put_node}),&["op","value"]),object(json!({"op":enumeration(&["put_edge"]),"value":put_edge}),&["op","value"])]});
        add(
            "graph_mutate",
            "graph:write",
            "Atomically put graph nodes and relationships with source evidence.",
            json!({"collection":name(),"mutations":array(mutations,32),"idempotency_key":name()}),
            &["collection", "mutations", "idempotency_key"],
        );
    }
    tools.sort_by(|a, b| a.name.cmp(&b.name));
    tools
}

// Only these closed, statically authored schema keywords are emitted above. Validating
// the advertised constraints before dispatch keeps all transports on the same contract.
pub(super) fn validate(schema: &Value, value: &Value) -> Result<()> {
    fn accepts(schema: &Value, value: &Value) -> bool {
        if let Some(variants) = schema["oneOf"].as_array() {
            return variants.iter().filter(|v| accepts(v, value)).count() == 1;
        }
        let kind_matches = |kind: &str| match kind {
            "object" => value.is_object(),
            "array" => value.is_array(),
            "boolean" => value.is_boolean(),
            "integer" => value.as_i64().is_some(),
            "number" => value.is_number(),
            "string" => value.is_string(),
            "null" => value.is_null(),
            _ => false,
        };
        let kind = &schema["type"];
        if !kind.as_str().is_some_and(kind_matches)
            && !kind
                .as_array()
                .is_some_and(|kinds| kinds.iter().any(|k| k.as_str().is_some_and(kind_matches)))
        {
            return false;
        }
        if schema.get("const").is_some_and(|v| v != value)
            || schema["enum"]
                .as_array()
                .is_some_and(|items| !items.contains(value))
        {
            return false;
        }
        match value {
            Value::Object(map) => {
                let required_ok = schema["required"].as_array().is_none_or(|keys| {
                    keys.iter()
                        .all(|k| k.as_str().is_some_and(|k| map.contains_key(k)))
                });
                required_ok
                    && map.iter().all(|(k, v)| {
                        schema["properties"]
                            .get(k)
                            .map_or(schema["additionalProperties"] != false, |p| accepts(p, v))
                    })
            }
            Value::Array(items) => {
                schema["minItems"]
                    .as_u64()
                    .is_none_or(|n| items.len() >= n as usize)
                    && schema["maxItems"]
                        .as_u64()
                        .is_none_or(|n| items.len() <= n as usize)
                    && items.iter().all(|v| accepts(&schema["items"], v))
            }
            Value::String(s) => {
                schema["minLength"]
                    .as_u64()
                    .is_none_or(|n| s.chars().count() >= n as usize)
                    && schema["maxLength"]
                        .as_u64()
                        .is_none_or(|n| s.chars().count() <= n as usize)
            }
            Value::Number(n) => n.as_f64().is_some_and(|n| {
                schema["minimum"].as_f64().is_none_or(|m| n >= m)
                    && schema["maximum"].as_f64().is_none_or(|m| n <= m)
            }),
            _ => true,
        }
    }
    accepts(schema, value)
        .then_some(())
        .ok_or(Error::Invalid("input does not match tool schema"))
}
