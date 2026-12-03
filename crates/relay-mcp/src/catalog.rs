use rmcp::{
    ErrorData,
    model::{Resource, ResourceTemplate, Tool, ToolAnnotations},
};
use serde_json::Value;

fn entries(caps: &Value) -> impl Iterator<Item = &Value> {
    caps["tools"].as_array().into_iter().flatten()
}

pub fn tools(caps: &Value) -> Result<Vec<Tool>, ErrorData> {
    if !caps["tools"].is_array() {
        return Err(ErrorData::internal_error(
            "Invalid RelayDB capabilities",
            None,
        ));
    }
    entries(caps)
        .map(|item| {
            let mut tool: Tool = serde_json::from_value(item.clone())
                .map_err(|_| ErrorData::internal_error("Invalid RelayDB tool schema", None))?;
            tool.annotations =
                Some(ToolAnnotations::new().read_only(item["readOnly"].as_bool().unwrap_or(false)));
            Ok(tool)
        })
        .collect()
}

pub fn has(caps: &Value, operation: &str) -> bool {
    entries(caps).any(|t| {
        t["name"]
            .as_str()
            .and_then(|n| n.strip_prefix("relaydb_v1_"))
            == Some(operation)
    })
}

const TEMPLATES: &[(&str, &str, &str)] = &[
    (
        "{collection}/schema",
        "schema",
        "Bounded document schema sample",
    ),
    (
        "{collection}/vector",
        "vector_info",
        "Count and dimensions from the authorized vector collection",
    ),
    (
        "{collection}/nodes/{id}/at/{valid_at}/schema",
        "graph_schema",
        "Observed labels and adjacent edge types for a node at a valid time",
    ),
];
const COLLECTION_PREFIX: &str = "relaydb://v1/collections/";

pub fn templates(caps: &Value) -> Vec<ResourceTemplate> {
    TEMPLATES
        .iter()
        .filter(|(_, op, _)| has(caps, op))
        .map(|(path, op, desc)| {
            ResourceTemplate::new(
                format!("{COLLECTION_PREFIX}{path}"),
                format!("collection-{op}"),
            )
            .with_description(*desc)
            .with_mime_type("application/json")
        })
        .collect()
}

pub fn template_call(uri: &str, caps: &Value) -> Result<Option<(&'static str, Value)>, ErrorData> {
    let Some(path) = uri.strip_prefix(COLLECTION_PREFIX) else {
        return Ok(None);
    };
    let missing = || ErrorData::resource_not_found("Unknown resource", None);
    if path.len() > 4096 || path.contains(['?', '#']) {
        return Err(missing());
    }
    fn decode(value: &str) -> Result<String, ErrorData> {
        if value.is_empty() {
            return Err(ErrorData::invalid_params("Empty resource parameter", None));
        }
        percent_encoding::percent_decode_str(value)
            .decode_utf8()
            .map(|s| s.into_owned())
            .map_err(|_| ErrorData::invalid_params("Invalid resource parameter", None))
    }
    let parts = path.split('/').collect::<Vec<_>>();
    let (op, args) = match parts.as_slice() {
        [collection, "schema"] => (
            "schema",
            serde_json::json!({"collection":decode(collection)?}),
        ),
        [collection, "vector"] => (
            "vector_info",
            serde_json::json!({"collection":decode(collection)?}),
        ),
        [collection, "nodes", id, "at", time, "schema"] => (
            "graph_schema",
            serde_json::json!({"collection":decode(collection)?,"id":decode(id)?,"valid_at":time.parse::<i64>().map_err(|_|missing())?}),
        ),
        _ => return Err(missing()),
    };
    if !has(caps, op) {
        return Err(missing());
    }
    Ok(Some((op, args)))
}

pub fn resources(caps: &Value) -> Vec<Resource> {
    [
        (
            "capabilities",
            &[][..],
            "Authorized tools, features, identity and project",
        ),
        ("usage", &[], "How to consume tool results and evidence"),
        (
            "schema",
            &["schema"],
            "Collection schema discovery parameters",
        ),
        ("query", &["query"], "Structured query input schema"),
        (
            "graph",
            &["graph_search"],
            "Available graph query and mutation schemas",
        ),
        (
            "vector",
            &["vector_search"],
            "Available vector input schemas",
        ),
        (
            "memory-policy",
            &["memory_recall", "persistent_memory_read"],
            "Persistent memory usage policy",
        ),
        (
            "persistent_memory",
            &["persistent_memory_read", "persistent_memory_write"],
            "Authorized versioned memory, temporal recall and lifecycle schemas",
        ),
        (
            "retrieval",
            &["retrieval_read", "retrieval_maintain"],
            "Search modes, index status and maintenance schemas",
        ),
        (
            "graphrag",
            &["graphrag_read", "graphrag_write"],
            "Knowledge ingestion and attributed context schemas",
        ),
        ("health", &["health"], "Authorized database health"),
    ]
    .into_iter()
    .filter(|(_, available, _)| available.is_empty() || available.iter().any(|op| has(caps, op)))
    .map(|(name, _, description)| {
        Resource::new(format!("relaydb://v1/{name}"), name)
            .with_description(description)
            .with_mime_type("application/json")
    })
    .collect()
}

pub fn input_schemas(caps: &Value, domain: &str) -> Value {
    entries(caps)
        .filter(|t| {
            t["name"]
                .as_str()
                .and_then(|n| n.strip_prefix("relaydb_v1_"))
                .is_some_and(|op| op == domain || op.starts_with(&format!("{domain}_")))
        })
        .cloned()
        .collect()
}

pub struct Recipe {
    pub name: &'static str,
    pub description: &'static str,
    required: &'static [&'static [&'static str]],
    pub instructions: &'static str,
}

pub fn prompts(caps: &Value) -> impl Iterator<Item = &'static Recipe> + '_ {
    const RECIPES: &[Recipe] = &[
        Recipe {
            name: "relaydb_v1_graphrag_ingestion",
            description: "Ingest evidence into a project graph",
            required: &[
                &["graphrag_write", "graphrag_read"],
                &["graph_mutate", "graph_search"],
            ],
            instructions: "Confirm the intended project and source. Use the GraphRAG tools if the current grant exposes them. Begin a versioned ingestion job, stage numbered parts, publish and verify source status. Reuse the same job identifier and payload on retry. Graph-enabled builds also expose source-backed graph mutations. Use retrieval output as evidence and keep inferred claims attributed.",
        },
        Recipe {
            name: "relaydb_v1_customer_preferences",
            description: "Retrieve sourced customer preferences",
            required: &[&["memory_recall"]],
            instructions: "Recall current preferences for the requested customer within the authorized project. Check temporal validity, provenance and visibility before using a preference.",
        },
        Recipe {
            name: "relaydb_v1_evidence_recommendation",
            description: "Prepare a recommendation with evidence",
            required: &[&["context"]],
            instructions: "Request bounded context for the decision. Cite supporting record references and dates. Explicitly identify missing or conflicting evidence.",
        },
        Recipe {
            name: "relaydb_v1_persistent_memory",
            description: "Store an authorized fact and verify recall",
            required: &[
                &["persistent_memory_read", "persistent_memory_write"],
                &["memory_create", "memory_recall"],
            ],
            instructions: "Confirm the fact, scope and evidence. Prefer the versioned persistent memory tools if available. Supply a stable mutation ID, then inspect the record and temporal history. Submit a correction against the observed version. Confirm forgetting explicitly and exclude credentials and incidental conversation.",
        },
        Recipe {
            name: "relaydb_v1_query_optimization",
            description: "Inspect a bounded query plan",
            required: &[&["explain", "query"]],
            instructions: "Use the explain tool with the requested filters. Identify supported constraints and propose a bounded query that preserves its meaning. Check pagination before requesting additional results.",
        },
    ];
    RECIPES.iter().filter(move |r| {
        r.required
            .iter()
            .any(|group| group.iter().all(|op| has(caps, op)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn knowledge_recipe_and_resources_follow_scoped_capabilities() {
        let caps = |operations: &[&str]| {
            json!({"tools":operations.iter().map(|op| json!({
                "name":format!("relaydb_v1_{op}")
            })).collect::<Vec<_>>()})
        };
        let has_recipe = |caps: &Value| {
            prompts(caps).any(|prompt| prompt.name == "relaydb_v1_graphrag_ingestion")
        };
        let maintenance = caps(&["graphrag_write", "retrieval_maintain"]);
        assert!(!has_recipe(&maintenance));
        let names: Vec<_> = resources(&maintenance)
            .into_iter()
            .map(|r| r.name)
            .collect();
        assert!(names.iter().any(|name| name == "graphrag"));
        assert!(names.iter().any(|name| name == "retrieval"));
        let schemas = input_schemas(&maintenance, "graphrag");
        assert_eq!(schemas, json!([{"name":"relaydb_v1_graphrag_write"}]));
        assert!(has_recipe(&caps(&["graphrag_write", "graphrag_read"])));
        assert!(has_recipe(&caps(&["graph_mutate", "graph_search"])));
        assert!(!has_recipe(&caps(&["graphrag_read", "graph_mutate"])));
    }
}
