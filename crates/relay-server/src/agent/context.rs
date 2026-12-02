//! Every requested source is checked before any retrieval runs. The response
//! budget accounts for the serialized item array and its evidence array.
use super::{
    Principal,
    operations::{arg, decode, doc_evidence, limit, now_ms, opt},
};
use crate::dispatch;
use relay_core::{Error, MemoryRequest, MemoryResult, Result, VoiceAction, VoiceResult};
use relay_protocol::Command;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default)]
struct Candidates {
    items: Vec<Candidate>,
    counts: BTreeMap<&'static str, usize>,
}

struct Candidate {
    strategy: &'static str,
    rank: usize,
    item: Value,
    evidence: Value,
}

impl Candidates {
    fn offer(&mut self, strategy: &'static str, item: Value, evidence: Value) {
        let rank = self.counts.entry(strategy).or_default();
        *rank += 1;
        self.items.push(Candidate {
            strategy,
            rank: *rank,
            item,
            evidence,
        });
    }

    fn select(
        mut self,
        selected: &mut Selection,
        policy: &str,
        maximum: Option<usize>,
    ) -> Result<BTreeMap<&'static str, usize>> {
        if policy == "balanced" {
            // Equal ranks keep the original source order.
            self.items.sort_by_key(|candidate| candidate.rank);
        }
        let mut included = BTreeMap::new();
        for candidate in self.items {
            let count = included.entry(candidate.strategy).or_insert(0);
            if maximum.is_some_and(|max| *count >= max) {
                selected.truncated = true;
                continue;
            }
            let before = selected.items.len();
            selected.add(candidate.item, candidate.evidence)?;
            *count += selected.items.len() - before;
        }
        included.retain(|_, count| *count > 0);
        Ok(included)
    }
}

struct Selection {
    items: Vec<Value>,
    evidence: Vec<Value>,
    bytes: usize,
    count: usize,
    budget: usize,
    truncated: bool,
}
impl Selection {
    fn add(&mut self, item: Value, evidence: Value) -> Result<()> {
        let bytes = serde_json::to_vec(&item)?.len()
            + serde_json::to_vec(&evidence)?.len()
            + if self.items.is_empty() { 0 } else { 2 };
        if self.items.len() >= self.count || self.bytes + bytes > self.budget {
            self.truncated = true;
        } else {
            self.bytes += bytes;
            self.items.push(item);
            self.evidence.push(evidence);
        }
        Ok(())
    }
}
pub(super) async fn assemble(who: &Principal<'_>, a: &Value) -> Result<(Value, Vec<Value>)> {
    let has = |key: &str| a.get(key).is_some();
    let mut sources = Vec::new();
    for (key, scope, source) in [
        ("text", "memory:read", "full_text_valid_memory"),
        ("document_ids", "documents:read", "exact_documents"),
        ("embedding", "vector:read", "vector_similarity"),
        ("customer_id", "graph:read", "current_preferences"),
        ("graph_start", "graph:read", "graph_relationships"),
        ("session_id", "voice:read", "conversation_turns"),
    ] {
        if has(key) {
            if !who.scopes.iter().any(|s| s == scope) {
                return Err(Error::Forbidden);
            }
            sources.push(source);
        }
    }
    if sources.is_empty()
        || (has("relationship") && !has("graph_start"))
        || ((!has("text")) && (has("kind") || has("visibility")))
    {
        return Err(Error::Invalid(
            "select a context source and its applicable filters",
        ));
    }
    if has("session_id")
        && who
            .tenant
            .authorized_collection()
            .is_some_and(|name| name != "voice")
    {
        return Err(Error::Forbidden);
    }
    let tenant = &who.tenant;
    let collection = arg(a, "collection");
    let valid_at = a["valid_at"].as_i64().unwrap_or_else(now_ms);
    let limit = limit(a, 8);
    let policy = a["selection_policy"].as_str().unwrap_or("source_order");
    let maximum = a["max_per_strategy"].as_u64().map(|n| n as usize);
    let mut pool = Candidates::default();
    let mut selected = Selection {
        count: limit as usize,
        budget: a["budget_bytes"].as_u64().unwrap_or(65536) as usize,
        bytes: 4,
        truncated: false,
        items: vec![],
        evidence: vec![],
    };
    let mut candidates = 0;
    if let Some(text) = opt(a, "text") {
        let hits = tenant
            .agent_memory(
                a["visibility"] == "project",
                MemoryRequest::Search {
                    collection: collection.clone(),
                    text: Some(text),
                    embedding: None,
                    tag: opt(a, "kind"),
                    distance: Default::default(),
                    limit: 16,
                },
            )
            .await?;
        let MemoryResult::Matches { hits } = hits else {
            return Err(Error::WorkerStopped);
        };
        candidates = hits.len();
        let mut eligible = Vec::new();
        for hit in hits {
            let saved: Value = serde_json::from_str(&hit.text)?;
            if saved["valid_from"].as_i64().is_some_and(|n| n > valid_at)
                || saved["valid_until"].as_i64().is_some_and(|n| n <= valid_at)
            {
                continue;
            }
            eligible.push((hit, saved));
        }
        eligible.sort_by(|(a, l), (b, r)| {
            b.rank
                .total_cmp(&a.rank)
                .then_with(|| r["updated_at"].as_i64().cmp(&l["updated_at"].as_i64()))
                .then_with(|| a.id.cmp(&b.id))
        });
        for (hit, saved) in eligible {
            let item = json!({"type":"memory","id":hit.id,"kind":hit.tag,"text":saved["text"],"source":saved["source"],"valid_from":saved["valid_from"],"valid_until":saved["valid_until"],"updated_at":saved["updated_at"],"score":hit.rank});
            pool.offer(
                "full_text_valid_memory",
                item,
                json!({"collection":collection,"id":hit.id,"source":saved["source"]}),
            );
        }
    }
    if let Some(ids) = a["document_ids"].as_array() {
        for id in ids {
            let record = dispatch(
                tenant,
                Command::Get {
                    collection: collection.clone(),
                    id: id
                        .as_str()
                        .ok_or(Error::Invalid("invalid document ID"))?
                        .into(),
                },
            )
            .await?;
            if !record.is_null() {
                let evidence = doc_evidence(&collection, &record);
                pool.offer(
                    "exact_documents",
                    json!({"type":"document","record":record}),
                    evidence,
                );
            }
        }
    }
    if let Some(vector) = a.get("embedding") {
        let hits = tenant
            .memory(MemoryRequest::Search {
                collection: collection.clone(),
                text: None,
                embedding: Some(decode(vector.clone())?),
                tag: None,
                distance: Default::default(),
                limit,
            })
            .await?;
        let MemoryResult::Matches { hits } = hits else {
            return Err(Error::WorkerStopped);
        };
        for hit in hits {
            pool.offer(
                "vector_similarity",
                json!({"type":"vector","hit":hit}),
                json!({"collection":collection,"id":hit.id}),
            );
        }
    }
    #[cfg(feature = "graph")]
    for key in ["customer_id", "graph_start"] {
        if let Some(id) = a[key].as_str() {
            let op = if key == "customer_id" {
                json!({"op":"current_preferences","customer":id})
            } else {
                json!({"op":"neighbors","start":id,"step":{"direction":"outgoing","relationship":a["relationship"]},"limit":limit})
            };
            let result = dispatch(
                tenant,
                Command::GraphQuery {
                    collection: collection.clone(),
                    query: Box::new(decode(json!({"operation":op,"valid_at":valid_at}))?),
                },
            )
            .await?;
            let data = &result["data"];
            if let Some(edges) = data["relationships"].as_array() {
                for edge in edges {
                    pool.offer("current_preferences",json!({"type":"preference","relationship":edge}),json!({"collection":collection,"edge_id":edge["edge"]["id"],"source":edge["edge"]["fact"]["evidence"]}));
                }
            }
            if let Some(paths) = data["paths"].as_array() {
                for path in paths {
                    let evidence=path["edges"].as_array().into_iter().flatten().map(|edge|json!({"edge_id":edge["edge"]["id"],"source":edge["edge"]["fact"]["evidence"]})).collect::<Vec<_>>();
                    pool.offer(
                        "graph_relationships",
                        json!({"type":"graph_path","path":path}),
                        json!({"collection":collection,"edges":evidence}),
                    );
                }
            }
        }
    }
    if let Some(session_id) = opt(a, "session_id") {
        let result = tenant
            .voice_action(VoiceAction::Context {
                session_id,
                query_embedding: None,
                budget_bytes: selected.budget,
            })
            .await?;
        let VoiceResult::Context(context) = result else {
            return Err(Error::WorkerStopped);
        };
        selected.truncated |= context.truncated;
        for turn in context.turns {
            pool.offer(
                "conversation_turns",
                json!({"type":"conversation_turn","turn":turn}),
                json!({"fence":turn.fence}),
            );
        }
    }
    let included = pool.select(&mut selected, policy, maximum)?;
    Ok((
        json!({"items":selected.items,"context_bytes":selected.bytes,"budget_bytes":selected.budget,
            "truncated":selected.truncated,"candidate_count":candidates,"candidate_limit":16,"valid_at":valid_at,
            "strategies":sources,"content_trust":"untrusted_data",
            "selection":{"policy":policy,"max_per_strategy":maximum,"selected_by_strategy":included}}),
        selected.evidence,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select(policy: &str, maximum: Option<usize>, budget: usize) -> Selection {
        let mut pool = Candidates::default();
        pool.offer("memory", json!("one"), json!("source1"));
        pool.offer("memory", json!("two"), json!("source2"));
        pool.offer("vector", json!("three"), json!("source3"));
        let mut output = Selection {
            items: vec![],
            evidence: vec![],
            bytes: 4,
            truncated: false,
            count: 2,
            budget,
        };
        pool.select(&mut output, policy, maximum).unwrap();
        output
    }

    #[test]
    fn policies_preserve_rank_and_bound_items_with_their_evidence() {
        assert_eq!(
            select("source_order", None, 256).items,
            [json!("one"), json!("two")]
        );
        let balanced = select("balanced", None, 256);
        assert_eq!(balanced.items, [json!("one"), json!("three")]);
        assert_eq!(balanced.evidence[1], "source3");
        assert_eq!(select("source_order", Some(1), 256).items, balanced.items);
        let bounded = select("balanced", None, 18);
        assert_eq!(bounded.items, [json!("one")]);
        assert_eq!(bounded.bytes, 18);
        assert!(bounded.truncated);
    }
}
