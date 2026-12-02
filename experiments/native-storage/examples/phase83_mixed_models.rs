//! Authenticated embedded voice and model interference under native checkpoints.
use std::{
    collections::BTreeMap,
    future::Future,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use relay_core::{
    Database, Direction, Distance, Document, Edge, Embedding, EventFilter, Fact, IndexDefinition,
    IndexField, IndexKind, IndexPredicate, MemoryEntry, MemoryRequest, MemoryResult, ModelMutation,
    Mutation, NativeDurability, Neighbor, Node, Options, SessionFence, Tenant, Traversal,
    VoiceAction, VoiceResult, VoiceTurn, WritePriority,
};
use serde_json::{Value, json};

const SHARDS: u32 = 4;
const COLLECTION: &str = "knowledge";
const SUPPORT_COLLECTION: &str = "support_evidence";
const SESSION: &str = "conversation";
const VOICE_CONTEXT_BYTES: usize = 8 * 1024;
const BUCKETS: usize = 64 * 16;

struct Histogram {
    counts: [u64; BUCKETS],
    samples: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            counts: [0; BUCKETS],
            samples: 0,
        }
    }
}

impl Histogram {
    fn record(&mut self, elapsed: Duration) {
        let nanos = (elapsed.as_nanos() as u64).max(1);
        let shift = nanos.ilog2() as usize;
        let base = 1_u64 << shift;
        let step = (base / 16).max(1);
        self.counts[shift * 16 + ((nanos - base) / step) as usize] += 1;
        self.samples += 1;
    }

    fn report(&self) -> Value {
        let percentile = |pct: u64| {
            let rank = (self.samples * pct).div_ceil(100);
            let mut seen = 0;
            for (i, count) in self.counts.iter().enumerate() {
                seen += count;
                if seen >= rank && rank > 0 {
                    let base = 1_u128 << (i / 16);
                    let step = (base / 16).max(1);
                    return Some((base + (1 + i % 16) as u128 * step - 1) as f64 / 1000.);
                }
            }
            None
        };
        json!({"samples": self.samples, "p50_us": percentile(50), "p95_us": percentile(95),
            "p99_us": percentile(99), "buckets": self.counts.iter().enumerate()
                .filter(|&(_, n)| *n > 0).collect::<Vec<_>>() })
    }
}

#[derive(Default)]
struct Stats {
    began: u64,
    complete: u64,
    drain: u64,
    errors: u64,
    overloaded_workflows: u64,
    optional_context_misses: u64,
    verified_contexts: u64,
    optional_support_misses: u64,
    verified_support_retrievals: u64,
    stage: BTreeMap<&'static str, Histogram>,
    failures: BTreeMap<&'static str, u64>,
    stage_overloads: BTreeMap<&'static str, u64>,
    first_error: Option<String>,
}

impl Stats {
    async fn timed<T>(
        &mut self,
        stage: &'static str,
        work: impl Future<Output = relay_core::Result<T>>,
    ) -> relay_core::Result<T> {
        let began = Instant::now();
        let result = work.await;
        if result.is_ok() {
            self.stage.entry(stage).or_default().record(began.elapsed());
        } else {
            *self.failures.entry(stage).or_default() += 1;
            if matches!(result, Err(relay_core::Error::Overloaded)) {
                *self.stage_overloads.entry(stage).or_default() += 1;
            }
        }
        result
    }

    fn finish(&mut self, began: Instant, deadline: Instant, result: Result<()>) {
        self.began += 1;
        match result {
            Ok(()) => {
                if Instant::now() < deadline {
                    self.complete += 1;
                } else {
                    self.drain += 1;
                }
                self.stage
                    .entry("workflow")
                    .or_default()
                    .record(began.elapsed());
            }
            Err(error) => {
                self.errors += 1;
                if matches!(
                    error.downcast_ref::<relay_core::Error>(),
                    Some(relay_core::Error::Overloaded)
                ) {
                    self.overloaded_workflows += 1;
                }
                self.first_error.get_or_insert_with(|| format!("{error:#}"));
            }
        }
    }

    fn report(&self) -> Value {
        json!({"attempts":self.began,"in_window":self.complete,"drain":self.drain,
            "errors":self.errors,"errors_by_stage":self.failures,"first_error":self.first_error,
            "overloaded_workflows":self.overloaded_workflows,
            "overloads_by_stage":self.stage_overloads,
            "optional_context_misses":self.optional_context_misses,
            "verified_contexts":self.verified_contexts,
            "optional_support_misses":self.optional_support_misses,
            "verified_support_retrievals":self.verified_support_retrievals,
            "latency": self.stage.iter().map(|(name, h)| (*name, h.report())).collect::<BTreeMap<_, _>>()})
    }
}

fn turn() -> VoiceTurn {
    VoiceTurn {
        transcript: "Remember the quiet room preference".into(),
        generated: "The quiet room preference is on file".into(),
    }
}

async fn seed_voice(tenant: &Tenant<'_>) -> Result<SessionFence> {
    let fence = tenant
        .open_voice_session(SESSION.into(), SESSION.into(), 3600)
        .await?
        .fence;
    tenant
        .voice_action(VoiceAction::SnapshotPut {
            fence: fence.clone(),
            lease: None,
            expected_version: None,
            value: json!({"agent":"concierge"}),
        })
        .await?;
    tenant
        .voice_action(VoiceAction::MemoryPut {
            fence: fence.clone(),
            lease: None,
            id: "quiet-room".into(),
            text: "Prefers a quiet room".into(),
            embedding: vec![1., 0.],
        })
        .await?;
    Ok(fence)
}

fn support_embedding(first: f32, second: f32) -> Vec<f32> {
    let mut embedding = vec![0.; 384];
    embedding[0] = first;
    embedding[1] = second;
    embedding
}

async fn seed_support_evidence(tenant: &Tenant<'_>) -> Result<()> {
    let result = tenant
        .memory(MemoryRequest::Upsert {
            collection: SUPPORT_COLLECTION.into(),
            entries: [
                (
                    "quiet-room-current",
                    "Quiet room preference confirmed by the guest for this stay",
                    "current",
                    support_embedding(1., 0.),
                ),
                (
                    "quiet-room-archived",
                    "Quiet room preference from the archived reservation",
                    "historical",
                    support_embedding(1., 0.),
                ),
                (
                    "checkout-policy",
                    "Guest confirmed the late checkout time",
                    "current",
                    support_embedding(0.5, 1.),
                ),
            ]
            .into_iter()
            .map(|(id, text, tag, embedding)| MemoryEntry {
                id: id.into(),
                text: text.into(),
                tag: Some(tag.into()),
                embedding,
            })
            .collect(),
        })
        .await?;
    ensure!(matches!(result, MemoryResult::Applied { affected: 3 }));
    let mismatched = tenant
        .memory(MemoryRequest::Search {
            collection: SUPPORT_COLLECTION.into(),
            text: None,
            embedding: Some(vec![1., 0.]),
            tag: None,
            distance: Distance::Cosine,
            limit: 1,
        })
        .await;
    ensure!(matches!(mismatched, Err(relay_core::Error::Invalid(_))));
    Ok(())
}

async fn support_context(tenant: &Tenant<'_>, stats: &mut Stats) -> Result<Option<Value>> {
    let result = stats
        .timed(
            "voice_hybrid_support",
            tenant.memory(MemoryRequest::Search {
                collection: SUPPORT_COLLECTION.into(),
                text: Some("quiet room preference".into()),
                embedding: Some(support_embedding(1., 0.)),
                tag: Some("current".into()),
                distance: Distance::Cosine,
                limit: 2,
            }),
        )
        .await;
    let Some(result) = optional_context(result)? else {
        stats.optional_support_misses += 1;
        return Ok(None);
    };
    let MemoryResult::Matches { hits } = result else {
        anyhow::bail!("expected support search matches");
    };
    let [first, second] = hits.as_slice() else {
        anyhow::bail!("expected exactly two current support matches");
    };
    ensure!(
        first.id == "quiet-room-current" && first.lexical_match && first.similarity == Some(1.)
    );
    ensure!(second.id == "checkout-policy" && !second.lexical_match);
    ensure!(hits.iter().all(|hit| hit.tag.as_deref() == Some("current")));
    stats.verified_support_retrievals += 1;
    Ok(Some(serde_json::to_value(hits)?))
}

async fn voice_cycle(
    tenant: &Tenant<'_>,
    fence: &mut SessionFence,
    cursor: &mut relay_core::StreamCursor,
    stats: &mut Stats,
    mixed: bool,
    quality_fixture: bool,
    retrieval_fixture: bool,
) -> Result<()> {
    let session = stats
        .timed("session", tenant.voice_session(SESSION.into()))
        .await?;
    ensure!(session.fence == *fence);
    let model_context = if mixed && quality_fixture {
        voice_model_context(tenant, stats).await?
    } else if mixed {
        let related = stats
            .timed(
                "voice_graph_context",
                tenant.traverse(COLLECTION.into(), preference_traversal()),
            )
            .await;
        let closest = stats
            .timed(
                "voice_exact_context",
                tenant.nearest(
                    COLLECTION.into(),
                    vector(0, 0).values,
                    Distance::Cosine,
                    preference_filter(),
                    3,
                ),
            )
            .await;
        let graph_available = match related {
            Ok(edges) => {
                ensure!(!edges.is_empty(), "voice graph context is empty");
                true
            }
            Err(relay_core::Error::Overloaded) => false,
            Err(error) => return Err(error.into()),
        };
        let vectors_available = match closest {
            Ok(neighbors) => {
                ensure!(neighbors.len() == 3, "incomplete voice vector context");
                true
            }
            Err(relay_core::Error::Overloaded) => false,
            Err(error) => return Err(error.into()),
        };
        // Exact model lookups are supplemental. Preserve the persisted session
        // workflow if a bounded model-reader slot is unavailable.
        stats.optional_context_misses += u64::from(!graph_available || !vectors_available);
        None
    } else {
        None
    };
    let support = if retrieval_fixture {
        support_context(tenant, stats).await?
    } else {
        None
    };
    let turn = turn();
    stats
        .timed(
            "finalize",
            tenant.commit_voice_turn(fence.clone(), turn.clone()),
        )
        .await?;
    let stored = stats
        .timed("transcript_read", tenant.voice_turn(fence.clone()))
        .await?;
    ensure!(stored.as_ref() == Some(&turn));
    let context = stats
        .timed(
            "context",
            tenant.voice_action(VoiceAction::Context {
                session_id: SESSION.into(),
                query_embedding: Some(vec![1., 0.]),
                budget_bytes: VOICE_CONTEXT_BYTES,
            }),
        )
        .await?;
    let VoiceResult::Context(context) = context else {
        anyhow::bail!("expected voice context")
    };
    ensure!(
        !context.turns.is_empty() && context.memories.iter().any(|item| item.id == "quiet-room")
    );
    let model_available = model_context.is_some();
    if model_available || support.is_some() {
        let began = Instant::now();
        ensure!(
            context
                .turns
                .iter()
                .any(|item| item.fence == *fence && item.transcript == turn.transcript)
        );
        let evidence = if retrieval_fixture {
            json!({"model": model_context, "support": support})
        } else {
            model_context.expect("model evidence was assembled")
        };
        let assembled =
            serde_json::to_vec(&json!({"conversation": context, "evidence": evidence}))?;
        ensure!(assembled.len() >= turn.transcript.len());
        stats
            .stage
            .entry("context_assembly")
            .or_default()
            .record(began.elapsed());
        stats.verified_contexts += u64::from(model_available);
    }
    let config = stats
        .timed(
            "agent_config",
            tenant.voice_action(VoiceAction::SnapshotRead {
                session_id: SESSION.into(),
            }),
        )
        .await?;
    ensure!(matches!(config, VoiceResult::Snapshot(Some(snapshot))
        if snapshot.value["agent"] == "concierge"));
    let events = stats
        .timed(
            "replay",
            tenant.read_events(
                Some(cursor.clone()),
                EventFilter {
                    collection: Some("voice".into()),
                    ..EventFilter::default()
                },
                32,
            ),
        )
        .await?;
    ensure!(
        events
            .events
            .iter()
            .any(|event| event.operation == "finalize_turn")
    );
    let next = stats
        .timed(
            "advance",
            tenant.advance_voice_turn(fence.clone(), format!("advance-{}", fence.turn_epoch)),
        )
        .await?;
    *cursor = events.cursor;
    *fence = next;
    Ok(())
}

fn optional_context<T>(result: relay_core::Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(relay_core::Error::Overloaded) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn voice_model_context(tenant: &Tenant<'_>, stats: &mut Stats) -> Result<Option<Value>> {
    let current = stats
        .timed(
            "voice_graph_context",
            tenant.traverse(COLLECTION.into(), preference_traversal()),
        )
        .await;
    let history = stats
        .timed(
            "voice_historical_context",
            tenant.traverse(
                COLLECTION.into(),
                Traversal {
                    at: 1,
                    ..preference_traversal()
                },
            ),
        )
        .await;
    let products = stats
        .timed(
            "voice_product_constraints",
            tenant.traverse(
                COLLECTION.into(),
                Traversal {
                    relationship: Some("compatible_with".into()),
                    ..preference_traversal()
                },
            ),
        )
        .await;
    let neighbors = stats
        .timed(
            "voice_exact_context",
            tenant.nearest(
                COLLECTION.into(),
                preference_embedding("quiet-room-knowledge", "declared").values,
                Distance::Cosine,
                preference_filter(),
                3,
            ),
        )
        .await;
    let (Some(current), Some(history), Some(products), Some(neighbors)) = (
        optional_context(current)?,
        optional_context(history)?,
        optional_context(products)?,
        optional_context(neighbors)?,
    ) else {
        stats.optional_context_misses += 1;
        return Ok(None);
    };
    ensure!(current.iter().any(
        |edge| edge.id == "quiet-room-preference" && edge.fact.evidence == "guest-confirmation"
    ));
    ensure!(
        !current
            .iter()
            .any(|edge| edge.id == "street-room-preference")
    );
    ensure!(
        history
            .iter()
            .any(|edge| edge.id == "street-room-preference")
    );
    ensure!(
        !history
            .iter()
            .any(|edge| edge.id == "quiet-room-preference")
    );
    ensure!(products.len() == 1 && products[0].id == "quiet-room-product");
    ensure!(
        matches!(neighbors.first(), Some(Neighbor { id, score }) if id == "quiet-room-knowledge" && *score == 1.)
    );
    ensure!(!neighbors.iter().any(|item| item.id == "excluded-knowledge"));
    let knowledge = neighbors
        .iter()
        .map(|row| json!({"id":row.id,"score":row.score}))
        .collect::<Vec<_>>();
    Ok(Some(
        json!({"preferences":current,"historical_preferences":history,"compatible_products":products,"knowledge":knowledge}),
    ))
}

fn fact(evidence: &str) -> Fact {
    Fact {
        evidence: evidence.into(),
        valid_from: 1,
        valid_until: None,
        inferred: false,
    }
}

fn edge(id: usize, evidence: &str) -> Edge {
    Edge {
        id: format!("edge-{id}"),
        from: "primary".into(),
        to: format!("node-{id}"),
        relationship: "prefers".into(),
        fact: fact(evidence),
    }
}

fn vector(id: usize, round: usize) -> Embedding {
    let mut values = vec![0.; 384];
    values[0] = 1.;
    values[1] = ((id + round) % 37) as f32 / 37.;
    Embedding {
        id: format!("vec-{id}"),
        values,
        metadata: preference_filter(),
    }
}

fn preference_embedding(id: &str, source: &str) -> Embedding {
    let mut values = vec![0.; 384];
    values[2] = 1.;
    Embedding {
        id: id.into(),
        values,
        metadata: BTreeMap::from([("source".into(), source.into())]),
    }
}

fn preference_filter() -> BTreeMap<String, String> {
    BTreeMap::from([("source".into(), "declared".into())])
}

fn preference_traversal() -> Traversal {
    Traversal {
        start: "primary".into(),
        direction: Direction::Outgoing,
        relationship: Some("prefers".into()),
        at: 2,
        hops: 2,
        max_edges: 8,
        max_examined: 32,
    }
}

async fn seed_models(tenant: &Tenant<'_>, quality_fixture: bool) -> Result<()> {
    tenant
        .define_index(
            COLLECTION.into(),
            IndexDefinition {
                name: "by_bucket".into(),
                fields: vec![IndexField {
                    field: "bucket".into(),
                    kind: IndexKind::Signed,
                }],
                unique: true,
            },
            false,
        )
        .await?;
    let node = |id| {
        ModelMutation::CreateNode(Node {
            id,
            properties: json!({}),
            fact: fact("seed"),
        })
    };
    tenant
        .model_transact(COLLECTION.into(), vec![node("primary".into())], None)
        .await?;
    for i in 0..4 {
        let mut records = vec![
            node(format!("node-{i}")),
            ModelMutation::CreateEdge(edge(i, "seed")),
        ];
        records.extend((i * 16..(i + 1) * 16).map(|id| ModelMutation::UpsertVector(vector(id, 0))));
        tenant
            .model_transact(COLLECTION.into(), records, None)
            .await?;
    }
    if quality_fixture {
        let relation = |id: &str, to: &str, relationship: &str, fact| {
            ModelMutation::CreateEdge(Edge {
                id: id.into(),
                from: "primary".into(),
                to: to.into(),
                relationship: relationship.into(),
                fact,
            })
        };
        tenant
            .model_transact(
                COLLECTION.into(),
                vec![
                    node("quiet-room".into()),
                    node("street-room".into()),
                    node("courtyard-suite".into()),
                    relation(
                        "quiet-room-preference",
                        "quiet-room",
                        "prefers",
                        Fact {
                            valid_from: 2,
                            ..fact("guest-confirmation")
                        },
                    ),
                    relation(
                        "street-room-preference",
                        "street-room",
                        "prefers",
                        Fact {
                            valid_until: Some(2),
                            ..fact("earlier-booking")
                        },
                    ),
                    relation(
                        "quiet-room-product",
                        "courtyard-suite",
                        "compatible_with",
                        fact("product-catalog"),
                    ),
                    ModelMutation::UpsertVector(preference_embedding(
                        "quiet-room-knowledge",
                        "declared",
                    )),
                    ModelMutation::UpsertVector(preference_embedding(
                        "excluded-knowledge",
                        "external",
                    )),
                ],
                None,
            )
            .await?;
    }
    Ok(())
}

async fn model_cycle(tenant: &Tenant<'_>, round: usize, stats: &mut Stats) -> Result<()> {
    let bucket = (round % 32) as i64;
    let evidence = format!("version-{round}");
    let ops = vec![
        ModelMutation::UpdateEdge(edge(round % 4, &evidence)),
        ModelMutation::UpsertVector(vector(round % 64, round)),
        ModelMutation::UpsertVector(vector((round + 1) % 64, round)),
        ModelMutation::Document(Mutation::Upsert {
            collection: COLLECTION.into(),
            document: Document {
                id: format!("doc-{bucket}"),
                body: json!({"bucket": bucket, "text": "o".repeat(8 * 1024), "version": round}),
            },
        }),
    ];
    stats
        .timed(
            "bulk_commit",
            tenant.model_transact_with_priority(
                COLLECTION.into(),
                ops,
                Some(format!("model-{round}")),
                WritePriority::Bulk,
            ),
        )
        .await?;
    let edges = stats
        .timed(
            "graph",
            tenant.traverse(COLLECTION.into(), preference_traversal()),
        )
        .await?;
    ensure!(edges.iter().any(|edge| edge.fact.evidence == evidence));
    let neighbors = stats
        .timed(
            "exact_vector",
            tenant.nearest(
                COLLECTION.into(),
                vector(round % 64, round).values,
                Distance::Cosine,
                preference_filter(),
                5,
            ),
        )
        .await?;
    ensure!(neighbors.len() == 5);
    let docs = stats
        .timed("indexed_overflow", async {
            let mut scan = tenant
                .scan_index(
                    COLLECTION.into(),
                    "by_bucket".into(),
                    IndexPredicate::Prefix(vec![json!(bucket)]),
                )
                .await?;
            scan.next_page(1).await
        })
        .await?;
    ensure!(docs.len() == 1 && docs[0].document.body["version"] == round);
    Ok(())
}

fn durability(mode: &str) -> Result<NativeDurability> {
    Ok(match mode {
        "independent" => NativeDurability::Independent,
        "grouped" => NativeDurability::Grouped(vec![vec![1, 2], vec![3, 4]]),
        "global" => NativeDurability::Global,
        _ => anyhow::bail!("use independent, grouped or global"),
    })
}

#[tokio::main(worker_threads = 6)]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    ensure!(
        args.len() >= 2,
        "usage: phase83_mixed_models <sqlite|sqlite-fullfsync|independent|grouped|global> <seconds> [voice-only] [phase84] [phase85-retrieval] [compact-events] [wal-pipeline] [compact-wal] [coalesced-checkpoints] [adaptive-groups]"
    );
    let mode = &args[0];
    let seconds = args[1].parse::<u64>()?;
    ensure!((1..=1800).contains(&seconds));
    let flags = &args[2..];
    ensure!(flags.iter().all(|flag| matches!(
        flag.as_str(),
        "voice-only"
            | "phase84"
            | "phase85-retrieval"
            | "compact-events"
            | "wal-pipeline"
            | "compact-wal"
            | "coalesced-checkpoints"
            | "adaptive-groups"
    )));
    let has = |flag| flags.iter().any(|value| value == flag);
    let mixed = !has("voice-only");
    let quality_fixture = has("phase84");
    let retrieval_fixture = has("phase85-retrieval");
    ensure!(!retrieval_fixture || quality_fixture);
    let native = !matches!(mode.as_str(), "sqlite" | "sqlite-fullfsync");
    ensure!(native || !mixed, "SQLite supports the voice-only fixture");
    ensure!(!has("compact-events") || native);
    ensure!(
        !has("wal-pipeline") && !has("compact-wal") && !has("adaptive-groups")
            || matches!(mode.as_str(), "global" | "grouped")
    );

    let temp = tempfile::tempdir()?;
    let mut options = Options::new(temp.path());
    options.native_storage = native;
    options.sqlite_fullfsync = mode == "sqlite-fullfsync";
    options.native_compact_events = has("compact-events");
    options.initial_shards = SHARDS;
    options.readers_per_shard = 1;
    if native {
        options.native_durability = durability(mode)?;
    }
    options.native_shared_wal.group_delay = Duration::from_micros(100);
    options.native_shared_wal.segment_bytes = 8 << 20;
    options.native_shared_wal.retained_bytes = 128 << 20;
    options.native_shared_wal.prepare_wal_envelopes = has("wal-pipeline");
    options.native_shared_wal.compact_wal = has("compact-wal");
    options.native_shared_wal.adaptive_groups = has("adaptive-groups");
    options.native_config.checkpoint_schedule =
        relay_storage_native::CheckpointSchedule::foreground_aware(0);
    if quality_fixture {
        options.native_config.cache_pages = 1024;
        options.native_config.dirty_cache_pages = 1024;
        options.native_config.checkpoint_bytes = 48 << 20;
        options.native_config.checkpoint_schedule.background_sync = true;
        options.native_shared_wal.group_delay = Duration::from_millis(1);
        options.native_shared_wal.segment_bytes = 64 << 20;
        options.native_shared_wal.retained_bytes = 256 << 20;
    } else {
        options.native_config.checkpoint_transactions = 16;
    }
    options.native_config.checkpoint_schedule.coalesce_dirty = has("coalesced-checkpoints");
    let configuration = json!({"shards":SHARDS,"readers_per_shard":options.readers_per_shard,
        "document_event_encoding":if options.native_compact_events {"compact-v1"} else {"json"},
        "native_cache_pages":options.native_config.cache_pages,
        "native_dirty_cache_pages":options.native_config.dirty_cache_pages,
        "prepare_wal_envelopes":options.native_shared_wal.prepare_wal_envelopes,
        "compact_wal":options.native_shared_wal.compact_wal,
        "adaptive_groups":options.native_shared_wal.adaptive_groups,
        "hybrid_support_fixture":retrieval_fixture,
        "coalesce_dirty":options.native_config.checkpoint_schedule.coalesce_dirty,
        "background_sync":options.native_config.checkpoint_schedule.background_sync,
        "checkpoint_transactions":options.native_config.checkpoint_transactions,
        "checkpoint_bytes":options.native_config.checkpoint_bytes,
        "shared_segment_bytes":options.native_shared_wal.segment_bytes,
        "shared_retained_budget_bytes":options.native_shared_wal.retained_bytes,
        "shared_group_delay_us":options.native_shared_wal.group_delay.as_micros(),
        "sqlite_fullfsync_requested":options.sqlite_fullfsync});
    let db = std::sync::Arc::new(Database::open(options).await?);
    let mut fixtures = Vec::new();
    for i in 0..SHARDS {
        let (shard, token) = db.provision_tenant(format!("tenant-{i}")).await?;
        let tenant = db.authenticate(&token).await?;
        let fence = seed_voice(&tenant).await?;
        if retrieval_fixture {
            seed_support_evidence(&tenant).await?;
        }
        if mixed {
            seed_models(&tenant, quality_fixture).await?;
        }
        fixtures.push((shard, token, fence, tenant.event_head().await?));
    }
    ensure!(
        fixtures
            .iter()
            .map(|fixture| fixture.0)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            == SHARDS as usize
    );
    let mut initial = BTreeMap::new();
    if native {
        for id in db.shard_ids() {
            initial.insert(id, db.native_shard_diagnostics(id).await?);
        }
    }
    let domains_before = db.native_durability_stats();
    let start = Instant::now() + Duration::from_millis(100);
    let deadline = start + Duration::from_secs(seconds);
    let mut workers = tokio::task::JoinSet::new();
    for (shard, token, mut fence, mut cursor) in fixtures {
        let voice_db = db.clone();
        let voice_token = token.clone();
        workers.spawn(async move {
            let tenant = voice_db.authenticate(&voice_token).await?;
            let mut stats = Stats::default();
            tokio::time::sleep_until(start.into()).await;
            while Instant::now() < deadline {
                let began = Instant::now();
                let result = voice_cycle(
                    &tenant,
                    &mut fence,
                    &mut cursor,
                    &mut stats,
                    mixed,
                    quality_fixture,
                    retrieval_fixture,
                )
                .await;
                let failed = result.is_err();
                stats.finish(began, deadline, result);
                if failed {
                    // Preserve a stable failure boundary instead of changing fences after errors.
                    break;
                }
            }
            Ok::<_, anyhow::Error>(
                json!({"workload":"voice","shard":shard,"result":stats.report()}),
            )
        });
        if mixed {
            let model_db = db.clone();
            workers.spawn(async move {
                let tenant = model_db.authenticate(&token).await?;
                let mut stats = Stats::default();
                tokio::time::sleep_until(start.into()).await;
                for round in 0.. {
                    let began = Instant::now();
                    if began >= deadline {
                        break;
                    }
                    let result = model_cycle(&tenant, round, &mut stats).await;
                    stats.finish(began, deadline, result);
                }
                Ok(json!({"workload":"model","shard":shard,"result":stats.report()}))
            });
        }
    }
    let mut results = Vec::new();
    let mut memory_samples = Vec::new();
    let mut observation = tokio::time::interval(Duration::from_secs(5));
    while !workers.is_empty() {
        tokio::select! {
            job = workers.join_next() => {
                if let Some(job) = job {
                    results.push(job??);
                }
            }
            _ = observation.tick(), if native => {
                memory_samples.push(json!({"elapsed_ms":start.elapsed().as_millis(), "native_usage":db.native_memory_usage()}));
            }
        }
    }

    let mut shards = Vec::new();
    for (id, before) in initial {
        let after = db.native_shard_diagnostics(id).await?;
        let (encoded, initial) = (after.document_bytes, before.document_bytes);
        shards.push(json!({"shard":id,
            "native_transactions":after.wal_commits.transactions - before.wal_commits.transactions,
            "local_commit_groups":after.wal_commits.groups - before.wal_commits.groups,
            "checkpoints":after.checkpoints.completed - before.checkpoints.completed,
            "checkpoint_ns":after.checkpoints.total_ns - before.checkpoints.total_ns,
            "data_bytes":after.data.write_bytes - before.data.write_bytes,
            "logical_wal_bytes":after.wal.write_bytes - before.wal.write_bytes,
            "data_syncs":after.data.syncs - before.data.syncs,
            "wal_syncs":after.wal.syncs - before.wal.syncs,
            "outbox_and_document_bytes": {
                "primary":encoded.primary - initial.primary,
                "secondary_index":encoded.secondary_index - initial.secondary_index,
                "event_outbox":encoded.event_outbox - initial.event_outbox,
                "idempotency":encoded.idempotency - initial.idempotency,
                "revision":encoded.revision - initial.revision,
            },
            "page_image_reuses":after.working_set.page_image_reuses - before.working_set.page_image_reuses,
        }));
    }
    let domains = db
        .native_durability_stats()
        .into_iter()
        .zip(domains_before)
        .map(|(after, before)| {
            json!({"shards": after.shards,
                "barriers":after.stats.barriers - before.stats.barriers,
                "transactions":after.stats.logical_transactions - before.stats.logical_transactions,
                "appended_bytes":after.stats.appended_bytes - before.stats.appended_bytes,
                "segment_syncs":after.stats.segment_file_syncs - before.stats.segment_file_syncs,
                "directory_syncs":after.stats.directory_syncs - before.stats.directory_syncs,
                "manifest_syncs":after.stats.manifest_file_syncs - before.stats.manifest_file_syncs,
                "peak_retained_bytes":after.stats.peak_retained_bytes,
                "retained_bytes":after.stats.retained_bytes,
                "recovery_required":after.stats.recovery_required,
            })
        })
        .collect::<Vec<_>>();
    let memory = db.native_memory_usage();
    std::sync::Arc::try_unwrap(db)
        .ok()
        .context("worker database handle outlived run")?
        .close()
        .await?;
    println!(
        "{}",
        serde_json::to_string(&json!({
            "mode":mode,"profile":if mixed {"voice-and-models"} else {"voice-only"},"seconds":seconds,
            "quality_fixture":quality_fixture,"configuration":configuration,
            "voice_context_budget_bytes":VOICE_CONTEXT_BYTES,
            "timing":"embedded database; starts before each workflow and drains one in flight per worker",
            "workers":results,"shards":shards,"durability_domains":domains,
            "native_memory_capacity_reserved_peak":memory,"native_memory_samples":memory_samples,
            "bucket_encoding":"nanos, 16 buckets per power of two",
        }))?
    );
    Ok(())
}
