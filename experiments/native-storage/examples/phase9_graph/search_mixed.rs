//! Paced foreground conversation retrieval concurrent with indexed mutations,
//! exact / approximate / lexical search, durable replay, rebuilds and checkpoints.
use super::*;
use relay_core::retrieval::{SearchRequest, SearchResult};

const COUNT: usize = 64;
const K: usize = 5;
const WINDOW: usize = 8;
const AUDIT: &str = "mixed-audit";
const SESSION: &str = "sustained-search";

fn id(i: usize) -> String {
    format!("item-{i:02}")
}
fn vid(i: usize) -> String {
    format!("emb-{i:02}")
}
fn embedding(i: usize, scale: f32) -> ModelMutation {
    let mut values = vec![0.; 384];
    values[i] = scale;
    ModelMutation::UpsertVector(Embedding {
        id: vid(i),
        values,
        metadata: BTreeMap::from([
            ("model".into(), "fixture".into()),
            ("model_version".into(), "1".into()),
        ]),
    })
}
fn definition() -> Result<ModelMutation> {
    Ok(ModelMutation::DefineSearchIndex(serde_json::from_value(
        json!({
            "source":"nodes","model":"fixture","model_version":"1","dimensions":384,
            "max_records":128,"max_index_bytes":4194304,"hnsw":{"m":12,"ef_construction":64}
        }),
    )?))
}
async fn seed(t: &Tenant<'_>) -> Result<()> {
    quality::seed(t).await?;
    for group in 0..COUNT / 8 {
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        for i in group * 8..(group + 1) * 8 {
            nodes.push(embedding(i, 1.));
            nodes.push(ModelMutation::PutNode {
                node: Node {
                    id: id(i),
                    fact: fact(&format!("catalog/item-{i:02}")),
                    properties: json!({
                        "text":format!("Compatible travel battery dock terminal model TD-{i:04}"),
                        "identifiers":[format!("TD-{i:04}")],"embedding_id":vid(i),"curved":i%8==0,
                        "available":true,"currency":"USD","price_minor":1000+i
                    }),
                },
                labels: vec!["IndexedProduct".into(), "Product".into()],
            });
            edges.push(ModelMutation::CreateEdge(edge(
                &format!("dock-{i}"),
                &id(i),
                "COMPATIBLE_WITH",
                "dock",
            )));
            edges.push(ModelMutation::CreateEdge(edge(
                &format!("display-{i}"),
                &id(i),
                "HAS_FEATURE",
                if i % 8 == 0 { "curved" } else { "battery" },
            )));
        }
        commit(t, nodes, Some(format!("seed-items-{group}"))).await?;
        commit(t, edges, Some(format!("seed-facts-{group}"))).await?;
    }
    commit(
        t,
        vec![definition()?],
        Some("define-sustained-index".into()),
    )
    .await?;
    t.search(
        COLLECTION.into(),
        SearchRequest::Rebuild { timeout_ms: 60_000 },
    )
    .await?;
    Ok(())
}

// The highest-similarity product in each block is explicitly ineligible. Nonzero
// scaling of catalog embeddings during writes preserves exact cosine ordering.
fn search_query(group: usize, mode: &str, fence: Option<&SessionFence>) -> Result<SearchRequest> {
    let mut values = vec![0_f32; 384];
    for j in 0..8 {
        values[group * 8 + j] = 1.0 - j as f32 / 10.;
    }
    let mut query = json!({"valid_at":20,"mode":"exact","limit":K,"rank_window":WINDOW,"ef":64,
        "filter":{"labels":["IndexedProduct"],"exclude":{"curved":true}},"timeout_ms":250,"max_result_bytes":131072});
    if mode != "bm25" {
        query["vector"] =
            json!({"model":"fixture","model_version":"1","distance":"cosine","embedding":values});
    }
    if mode == "ann" || mode == "context" {
        query["mode"] = json!("hnsw");
    }
    if mode == "bm25" || mode == "context" {
        query["text"] = json!({"text":"travel battery dock","mode":"terms"});
    }
    if mode == "context" {
        // Exclusion for this query comes from the customer's historical DISLIKES
        // correction evaluated against HAS_FEATURE, rather than a scalar filter.
        query["filter"] = json!({});
        query["eligibility"] = json!({"op":"products","customer":"buyer",
            "candidates":{"by":"ids","ids":(group*8..group*8+8).map(id).collect::<Vec<_>>()},
            "constraints":{"compatible_with":["dock"],"require_available":true}});
        query["voice_fence"] = serde_json::to_value(fence)?;
        query["rank_window"] = json!(K);
    }
    Ok(SearchRequest::Query {
        query: Box::new(serde_json::from_value(query)?),
    })
}

#[derive(Default)]
struct Quality {
    ann_hits: usize,
    ann_possible: usize,
    ann_plans: u64,
    exact_plans: u64,
    text_plans: u64,
    fallback_plans: u64,
    hybrid_plans: u64,
    evidence: usize,
    returned: usize,
}
impl Quality {
    fn verify(&mut self, result: SearchResult, mode: &str, group: usize) -> Result<()> {
        let SearchResult::Matches {
            hits,
            approximate,
            incomplete,
            plan,
            graph,
            ..
        } = result
        else {
            return Err(Error::Invalid("expected retrieval result"));
        };
        if hits.len() != K {
            return Err(Error::Invalid("retrieval returned too few results"));
        }
        let expected: Vec<_> = (1..=K).map(|j| id(group * 8 + j)).collect();
        if mode == "exact" && !hits.iter().map(|h| &h.id).eq(expected.iter()) {
            return Err(Error::Invalid(
                "exact result differs from constructed ground truth",
            ));
        }
        if approximate && !incomplete {
            return Err(Error::Invalid("unmarked approximate result"));
        }
        for h in &hits {
            let i =
                h.id.strip_prefix("item-")
                    .and_then(|s| s.parse::<usize>().ok())
                    .ok_or(Error::Invalid("foreign product returned"))?;
            if i >= COUNT || i % 8 == 0 || (mode == "context" && i / 8 != group) {
                return Err(Error::Invalid("hard exclusion or graph scope violated"));
            }
            if h.evidence.as_deref() != Some(format!("catalog/item-{i:02}").as_str())
                || h.embedding_id.as_deref() != Some(vid(i).as_str())
            {
                return Err(Error::Invalid("incorrect retrieval evidence"));
            }
            self.returned += 1;
            self.evidence += 1;
        }
        if mode == "ann" && approximate {
            self.ann_hits += hits.iter().filter(|h| expected.contains(&h.id)).count();
            self.ann_possible += K;
            self.ann_plans += 1;
        }
        if mode == "exact" {
            self.exact_plans += 1;
        }
        if mode == "bm25" {
            self.text_plans += 1;
        }
        if mode == "context" {
            let Some(GraphData::Context { preferences, .. }) = graph.as_deref() else {
                return Err(Error::Invalid("missing graph-supported customer context"));
            };
            if !preferences
                .iter()
                .any(|e| e.edge.id == "correction" && !e.edge.fact.inferred)
            {
                return Err(Error::Invalid("missing current explicit correction"));
            }
            self.hybrid_plans += 1;
        }
        if plan.contains("fallback") || plan == "stream_exact" {
            self.fallback_plans += 1;
        }
        Ok(())
    }
    fn emit(&self, lane: &str) {
        println!(
            "{}",
            json!({"type":"search_quality","lane":lane,"ann_hits_at_5":self.ann_hits,"ann_possible_at_5":self.ann_possible,
            "actual_ann_queries":self.ann_plans,"exact_verified":self.exact_plans,"bm25_verified":self.text_plans,"hybrid_verified":self.hybrid_plans,
            "fallback_plans":self.fallback_plans,"returned":self.returned,"evidence_verified":self.evidence,
            "constraint_violations":0})
        );
    }
}

#[derive(Default)]
struct Measured {
    latency: Times,
    overloads: Vec<(u64, String)>,
    offered: u64,
}
impl Measured {
    fn record<T>(
        &mut self,
        result: Result<T>,
        start: Instant,
        epoch: Instant,
    ) -> Result<Option<T>> {
        self.offered += 1;
        match result {
            Ok(value) => {
                self.latency.add(start);
                Ok(Some(value))
            }
            Err(e @ (Error::Overloaded | Error::GraphOverload(_))) => {
                self.overloads
                    .push((epoch.elapsed().as_micros() as u64, e.to_string()));
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
    fn emit(&self, name: &str) {
        self.latency.emit(name, 1);
        println!(
            "{}",
            json!({"type":"search_acceptance","operation":name,"offered":self.offered,
            "completed":self.latency.0.len(),"refused":self.overloads.len(),"rejection_us_and_reason":self.overloads})
        );
    }
}

struct Lane {
    start: Instant,
    end: Instant,
    next: Instant,
    period: Duration,
    scheduled: u64,
    missed: u64,
}
impl Lane {
    fn new(start: Instant, seconds: u64, offset_ms: u64, period_ms: u64) -> Self {
        Self {
            start,
            end: start + Duration::from_secs(seconds),
            next: start + Duration::from_millis(offset_ms),
            period: Duration::from_millis(period_ms),
            scheduled: 0,
            missed: 0,
        }
    }
    async fn tick(&mut self) -> Option<Instant> {
        while self.next < self.end {
            let scheduled = self.next;
            self.next += self.period;
            self.scheduled += 1;
            tokio::time::sleep_until(scheduled.into()).await;
            if scheduled.elapsed() >= self.period {
                self.missed += 1;
                continue;
            }
            return Some(scheduled);
        }
        None
    }
    fn emit(&self, name: &str) {
        println!(
            "{}",
            json!({"type":"search_schedule","lane":name,"scheduled":self.scheduled,
        "missed_arrivals":self.missed,"elapsed_ms":self.start.elapsed().as_millis(),"period_ms":self.period.as_millis()})
        );
    }
}

async fn foreground(
    t: &Tenant<'_>,
    mut fence: SessionFence,
    mut lane: Lane,
) -> Result<(usize, u64)> {
    let (mut turns, mut context, mut advance) = (
        Measured::default(),
        Measured::default(),
        Measured::default(),
    );
    let mut quality = Quality::default();
    let mut i = 0usize;
    let mut logical = 0u64;
    while let Some(scheduled) = lane.tick().await {
        let transcript = format!("Final turn {i}: travel battery dock compatibility");
        let turn = VoiceTurn {
            transcript: transcript.clone(),
            generated: "Checking product evidence.".into(),
        };
        let advance_key = format!("phase10-advance-{i}");
        let input_bytes = serde_json::to_vec(&(&fence, &turn))?.len()
            + serde_json::to_vec(&(&fence, &advance_key))?.len();
        let committed = turns.record(
            t.commit_voice_turn(fence.clone(), turn).await,
            scheduled,
            lane.start,
        )?;
        if committed.is_none() {
            continue;
        }
        let start = Instant::now();
        let assembled = async {
            let history = t
                .voice_action(VoiceAction::Context {
                    session_id: fence.session_id.clone(),
                    query_embedding: None,
                    budget_bytes: 4096,
                })
                .await?;
            let VoiceResult::Context(history) = history else {
                return Err(Error::Invalid("missing voice history"));
            };
            if !history
                .turns
                .iter()
                .any(|x| x.transcript == transcript && x.fence == fence)
            {
                return Err(Error::Invalid("missing finalized fenced turn"));
            }
            t.search(
                COLLECTION.into(),
                search_query(i % 8, "context", Some(&fence))?,
            )
            .await
        }
        .await;
        if let Some(result) = context.record(assembled, start, lane.start)? {
            quality.verify(result, "context", i % 8)?;
        }
        let start = Instant::now();
        fence = advance
            .record(
                t.advance_voice_turn(fence.clone(), advance_key).await,
                start,
                lane.start,
            )?
            .ok_or(Error::Overloaded)?;
        i += 1;
        logical += input_bytes as u64;
    }
    if quality.hybrid_plans == 0 {
        return Err(Error::Invalid(
            "voice retrieval remained unavailable throughout the window",
        ));
    }
    turns.emit("foreground_scheduled_durable_turn");
    context.emit("foreground_history_and_fenced_hybrid_search");
    advance.emit("foreground_advance");
    quality.emit("foreground");
    lane.emit("foreground");
    Ok((i, logical))
}

async fn ranking(t: &Tenant<'_>, mut lane: Lane) -> Result<()> {
    let mut metrics: [Measured; 3] = Default::default();
    let mut quality = Quality::default();
    let mut i = 0;
    while lane.tick().await.is_some() {
        for (n, mode) in ["exact", "ann", "bm25"].iter().enumerate() {
            let query = search_query(i % 8, mode, None)?;
            let start = Instant::now();
            if let Some(result) =
                metrics[n].record(t.search(COLLECTION.into(), query).await, start, lane.start)?
            {
                quality.verify(result, mode, i % 8)?;
            }
        }
        i += 1;
    }
    for (s, name) in metrics.iter().zip(["exact", "ann", "bm25"]) {
        s.emit(name);
    }
    if quality.ann_plans == 0 || quality.exact_plans == 0 || quality.text_plans == 0 {
        return Err(Error::Invalid("search plan family unexercised"));
    }
    quality.emit("ranking");
    lane.emit("ranking");
    Ok(())
}

async fn ingestion(t: &Tenant<'_>, mut lane: Lane) -> Result<(usize, u64)> {
    let mut metrics = Measured::default();
    let mut n = 0;
    let mut logical = 0;
    while let Some(scheduled) = lane.tick().await {
        let mut preference = edge("battery-pref", "buyer", "PREFERS", "battery");
        preference.fact.valid_from = (n % 16) as i64;
        let changes = vec![
            ModelMutation::UpdateEdge(preference),
            embedding(n % COUNT, 1. + (n % 3) as f32),
            vector(&format!("feed-{}", n % 32), 1., n as f32),
            ModelMutation::Document(Mutation::Upsert {
                collection: AUDIT.into(),
                document: Document {
                    id: format!("audit-{n}"),
                    body: json!({"accepted_batch":n}),
                },
            }),
        ];
        let key = format!("phase10-bulk-{n}");
        let bytes = serde_json::to_vec(&(COLLECTION, &changes, &key))?.len() as u64;
        if metrics
            .record(commit(t, changes, Some(key)).await, scheduled, lane.start)?
            .is_some()
        {
            n += 1;
            logical += bytes;
        }
    }
    metrics.emit("scheduled_background_batch");
    lane.emit("background_ingest");
    Ok((n, logical))
}

struct Replay {
    tx: Option<String>,
    part: usize,
    cursor: StreamCursor,
    rows: u64,
    audit: usize,
}
impl Replay {
    async fn read(&mut self, t: &Tenant<'_>) -> Result<bool> {
        let page = t
            .read_events(Some(self.cursor.clone()), EventFilter::default(), 96)
            .await?;
        let mut prev = self.cursor.sequence;
        for e in &page.events {
            if e.sequence <= prev || e.tenant_id != t.id() || e.partition_id != t.partition_id() {
                return Err(Error::Invalid("event order or scope violated"));
            }
            if e.collection == COLLECTION || e.collection == AUDIT {
                let (collection, expected) = match self.part {
                    0 => (COLLECTION, "battery-pref".to_string()),
                    1 => (COLLECTION, vid(self.audit % COUNT)),
                    2 => (COLLECTION, format!("feed-{}", self.audit % 32)),
                    3 => (AUDIT, format!("audit-{}", self.audit)),
                    _ => unreachable!(),
                };
                if self.part == 0 {
                    self.tx = Some(e.transaction_id.clone());
                }
                if collection != e.collection
                    || expected != e.record_id
                    || self.tx.as_ref() != Some(&e.transaction_id)
                {
                    return Err(Error::Invalid(
                        "lost, reordered or partial bulk transaction during replay",
                    ));
                }
                self.part = (self.part + 1) % 4;
                if self.part == 0 {
                    self.audit += 1;
                    self.tx = None;
                }
            } else if self.part != 0 {
                return Err(Error::Invalid("interleaved logical transactions"));
            }
            prev = e.sequence;
        }
        self.rows += page.events.len() as u64;
        self.cursor = page.cursor;
        Ok(page.has_more)
    }
}
async fn replay(t: &Tenant<'_>, mut state: Replay, mut lane: Lane) -> Result<Replay> {
    let mut metrics = Measured::default();
    while let Some(scheduled) = lane.tick().await {
        metrics.record(state.read(t).await, scheduled, lane.start)?;
    }
    metrics.emit("scheduled_event_replay");
    lane.emit("event_replay");
    Ok(state)
}

async fn maintain(t: &Tenant<'_>, db: &Database, mut lane: Lane) -> Result<()> {
    let (mut rebuild, mut checkpoint) = (Measured::default(), Measured::default());
    while let Some(scheduled) = lane.tick().await {
        let result = t
            .search(
                COLLECTION.into(),
                SearchRequest::Rebuild { timeout_ms: 60_000 },
            )
            .await;
        if let Some(result) = rebuild.record(result, scheduled, lane.start)? {
            let SearchResult::Index { state } = result else {
                return Err(Error::Invalid("missing background index state"));
            };
            if !state.ready || state.vectors < COUNT {
                return Err(Error::Invalid(
                    "index rebuild did not cover source snapshot",
                ));
            }
            println!(
                "{}",
                json!({"type":"search_rebuild","elapsed_ms":lane.start.elapsed().as_millis(),"entries":state.records,
                "vectors":state.vectors,"retained_bytes":state.retained_bytes,"watermark":state.indexed_watermark})
            );
        }
        let started = Instant::now();
        let result = if db.native_memory_usage().is_some() {
            db.checkpoint_native_shard(t.shard_id()).await
        } else {
            db.checkpoint(CheckpointMode::Passive).await.map(|_| ())
        };
        checkpoint.record(result, started, lane.start)?;
    }
    rebuild.emit("scheduled_index_rebuild");
    checkpoint.emit("background_checkpoint");
    lane.emit("maintenance");
    Ok(())
}

pub(super) struct Recovery {
    turns: usize,
    replay: Replay,
    commits: usize,
}
pub(super) async fn run(
    db: &Database,
    t: &Tenant<'_>,
    seconds: usize,
    start: Instant,
) -> Result<Recovery> {
    if !(16..=7200).contains(&seconds) {
        return Err(Error::Invalid(
            "sustained duration must be 16 to 7200 seconds",
        ));
    }
    seed(t).await?;
    let session = t
        .open_voice_session(SESSION.into(), "customer-service".into(), 3600)
        .await?;
    let replay_state = Replay {
        cursor: t.event_head().await?,
        rows: 0,
        audit: 0,
        tx: None,
        part: 0,
    };
    let io = sqlite_sync::Snapshot::now();
    let wall_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_millis()
    };
    let epoch = Instant::now();
    let start_ms = wall_ms();
    let seconds = seconds as u64;
    if db.native_memory_usage().is_some() {
        counters(db, "search_window_start", start).await?;
    }
    println!(
        "{}",
        json!({"type":"search_window_start","unix_ms":start_ms,"seconds":seconds,"catalog_items":COUNT,"dimensions":384,"rank_window":WINDOW,
        "foreground_period_ms":500,"ranking_period_ms":250,"ingest_period_ms":500,"replay_period_ms":250,"maintenance_period_ms":15000})
    );
    let ((turns, voice_bytes), (), (commits, bytes), replay_state, ()) = tokio::try_join!(
        foreground(t, session.fence, Lane::new(epoch, seconds, 0, 500)),
        ranking(t, Lane::new(epoch, seconds, 30, 250)),
        ingestion(t, Lane::new(epoch, seconds, 65, 500)),
        replay(t, replay_state, Lane::new(epoch, seconds, 95, 250)),
        maintain(t, db, Lane::new(epoch, seconds, 200, 15_000))
    )?;
    tokio::time::sleep_until((epoch + Duration::from_secs(seconds)).into()).await;
    if db.native_memory_usage().is_some() {
        counters(db, "search_window_end", start).await?;
    }
    let sqlite = sqlite_sync::Snapshot::now().since(&io);
    println!(
        "{}",
        json!({"type":"search_window_end","window_elapsed_ns":epoch.elapsed().as_nanos(),"acknowledged_bulk":commits,
        "unix_ms":wall_ms(),"acknowledged_turns":turns,"voice_encoded_input_bytes":voice_bytes,"total_encoded_mutation_args_bytes":bytes+voice_bytes,"bulk_encoded_input_bytes":bytes,"live_event_rows":replay_state.rows,"live_audit":replay_state.audit,"sqlite_vfs":sqlite})
    );
    Ok(Recovery {
        turns,
        replay: replay_state,
        commits,
    })
}
pub(super) async fn recover(t: &Tenant<'_>, mut state: Recovery) -> Result<()> {
    while state.replay.read(t).await? {}
    if state.commits != state.replay.audit
        || state.replay.part != 0
        || state.replay.rows != (state.turns + 4 * state.commits) as u64
    {
        return Err(Error::Invalid(
            "acknowledged batches differ from recovered event history",
        ));
    }
    if state.commits > 0
        && t.get(AUDIT.into(), format!("audit-{}", state.commits - 1))
            .await?
            .is_none_or(|d| d.body["accepted_batch"] != json!(state.commits - 1))
    {
        return Err(Error::Invalid(
            "last acknowledged document missing after reopen",
        ));
    }
    let mut quality = Quality::default();
    quality.verify(
        t.search(COLLECTION.into(), search_query(0, "exact", None)?)
            .await?,
        "exact",
        0,
    )?;
    t.search(
        COLLECTION.into(),
        SearchRequest::Rebuild { timeout_ms: 60_000 },
    )
    .await?;
    t.search(COLLECTION.into(), SearchRequest::Verify).await?;
    quality.verify(
        t.search(COLLECTION.into(), search_query(0, "ann", None)?)
            .await?,
        "ann",
        0,
    )?;
    if quality.ann_plans != 1 {
        return Err(Error::Invalid("reopened index failed ANN probe"));
    }
    println!(
        "{}",
        json!({"type":"search_recovery","acknowledged_batches":state.commits,"ordered_audit_events":state.replay.audit,"complete_four_event_transactions":state.replay.audit,"voice_turn_events":state.turns,
        "replayed_events":state.replay.rows,"exact_before_rebuild":true,"verified_rebuilt_ann":true})
    );
    Ok(())
}
