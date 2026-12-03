use super::ingest::{Store, entity_id};
use super::*;
use crate::retrieval::{SearchQuery, SearchRequest, SearchResult};
use crate::retrieval_text::TextMode;
use crate::{
    Direction, GraphCandidates, GraphData, GraphLimits, GraphOperation, GraphQuery, GraphStep,
};

const MAX_PATHS_PER_TRAVERSAL: usize = 16;

impl ContextLimits {
    fn validate(&self) -> Result<()> {
        if !(1..=32).contains(&self.max_records)
            || !(1024..=128 << 10).contains(&self.max_bytes)
            || !(256..=128 << 10).contains(&self.max_tokens)
            || !(1..=2000).contains(&self.timeout_ms)
        {
            return Err(Error::Invalid(
                "knowledge context budgets exceed their bounds",
            ));
        }
        Ok(())
    }
}

impl GraphExpansion {
    fn validate(&self) -> Result<()> {
        if !(1..=4).contains(&self.entities.len()) || !(1..=3).contains(&self.depth) {
            return Err(Error::Invalid(
                "knowledge expansion requires one to four entities and depth one to three",
            ));
        }
        for id in &self.entities {
            validate_name(id)?;
        }
        Ok(())
    }
}

fn mark(context: &mut EvidenceContext, reason: &str) {
    context.complete = false;
    if !context
        .limitations
        .iter()
        .any(|limitation| limitation == reason)
    {
        context.limitations.push(reason.to_owned());
    }
}

fn remaining_ms(deadline: tokio::time::Instant) -> Result<u64> {
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let millis = remaining.as_millis();
    if millis == 0 {
        return Err(Error::GraphOverload(crate::GraphOverloadReason::Deadline));
    }
    Ok(millis as u64)
}

fn graph_limits(deadline: tokio::time::Instant) -> Result<GraphLimits> {
    Ok(GraphLimits {
        max_depth: 3,
        max_nodes: 64,
        max_edges: 128,
        max_intermediate: 256,
        max_memory_bytes: 512 << 10,
        max_result_bytes: 64 << 10,
        timeout_ms: remaining_ms(deadline)?,
    })
}

fn constrained(filter: &SearchFilter) -> bool {
    filter.ids.is_some()
        || !filter.labels.is_empty()
        || !filter.equal.is_empty()
        || !filter.exclude.is_empty()
        || !filter.ranges.is_empty()
}

pub(super) async fn run(
    tenant: &Tenant<'_>,
    collection: &str,
    query: ContextQuery,
) -> Result<EvidenceContext> {
    query.limits.validate()?;
    if let Some(expansion) = &query.expansion {
        expansion.validate()?;
    }
    if query.conversation.is_some() && query.voice_fence.is_none() {
        return Err(Error::Invalid(
            "conversation context requires a live voice fence",
        ));
    }
    let label = match &query.retrieval {
        RetrievalMode::Identifier { .. } => PermitWork::ContextIdentifier,
        RetrievalMode::Structured { .. } => PermitWork::ContextStructured,
        RetrievalMode::Lexical { .. } => PermitWork::ContextLexical,
        RetrievalMode::Vector { .. } => PermitWork::ContextVector,
        RetrievalMode::Hybrid { .. } => PermitWork::ContextHybrid,
        RetrievalMode::Graph { .. } => PermitWork::ContextGraph,
    };
    let permit = tenant
        .db
        .context_permit_trace
        .try_acquire(&tenant.db.knowledge_contexts, label)
        .map_err(|_| {
            tenant.db.search_refusals[4].fetch_add(1, Ordering::Relaxed);
            Error::GraphOverload(crate::GraphOverloadReason::ContextSlots)
        })?;
    let _memory = tenant.reserve_native_request(4 << 20)?;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(query.limits.timeout_ms);
    let fence = query.voice_fence.clone();
    let operation = async {
        // Keep the large assembly state out of both fenced and direct poll
        // paths when the worker timing scope wraps this operation.
        let work = Box::pin(assemble(tenant, collection, query, deadline));
        if let Some(fence) = fence {
            let mut voice = tenant.voice_cancellation(fence).await?;
            let output = voice.run(work).await.ok_or(Error::StaleFence)??;
            if voice.is_cancelled() {
                return Err(Error::StaleFence);
            }
            Ok(output)
        } else {
            work.await
        }
    };
    tokio::time::timeout_at(
        deadline,
        crate::worker::measure_permit_workers(permit.span(), operation),
    )
    .await
    .map_err(|_| Error::GraphOverload(crate::GraphOverloadReason::Deadline))?
}

async fn assemble(
    tenant: &Tenant<'_>,
    collection: &str,
    query: ContextQuery,
    deadline: tokio::time::Instant,
) -> Result<EvidenceContext> {
    let ContextQuery {
        valid_at,
        retrieval,
        limits,
        expansion,
        eligibility,
        voice_fence,
        conversation,
    } = query;
    let store = Store::new(tenant, collection);
    let watermark = store.watermark().await?.source_watermark;
    crate::PermitTiming::record_knowledge(|| {
        crate::permit_timing::KnowledgeTraceEvent::ContextStart {
            watermark: watermark.clone(),
        }
    });
    let mut context = EvidenceContext {
        plan: String::new(),
        plan_details: None,
        eligible: None,
        watermark,
        complete: true,
        approximate: false,
        reranker: None,
        estimated_tokens: 0,
        evidence: vec![],
        conversation: None,
        paths: vec![],
        conflicts: vec![],
        constraints: eligibility.clone(),
        limitations: vec![],
    };
    let mut graph_expansion = None;
    let mut selected = vec![];
    let mut paths = vec![];
    let mut only_selected = eligibility.is_some();
    match retrieval {
        RetrievalMode::Structured { mut filter } => {
            if eligibility.is_some() {
                return Err(Error::Invalid(
                    "structured knowledge retrieval takes its own graph predicates",
                ));
            }
            only_selected = !filter.labels.is_empty() || !filter.properties.is_empty();
            filter.labels.push(CHUNK_LABEL.into());
            let candidates = filter
                .properties
                .iter()
                .find(|(_, value)| crate::graph_store::can_probe_property_equality(value))
                .map_or_else(
                    || GraphCandidates::Label {
                        label: CHUNK_LABEL.into(),
                    },
                    |(name, value)| GraphCandidates::Property {
                        name: name.clone(),
                        value: value.clone(),
                    },
                );
            let result = tenant
                .graph_query_detailed(
                    collection.to_owned(),
                    GraphQuery {
                        valid_at,
                        recorded_at: None,
                        limits: graph_limits(deadline)?,
                        operation: GraphOperation::FindNodes {
                            candidates,
                            filter,
                            limit: limits.max_records + 1,
                        },
                    },
                )
                .await?;
            let GraphData::Nodes { nodes } = result.data else {
                return Err(Error::Layout(
                    "unexpected knowledge structure result".into(),
                ));
            };
            if nodes.len() > limits.max_records {
                mark(&mut context, "record_limit");
            }
            selected.extend(
                nodes
                    .into_iter()
                    .take(limits.max_records)
                    .map(|node| (node.node.id, None)),
            );
            context.plan = "structured".into();
        }
        RetrievalMode::Graph { entities, depth } => {
            if eligibility.is_some() {
                return Err(Error::Invalid(
                    "graph knowledge retrieval takes explicit entity roots",
                ));
            }
            graph_expansion = Some(GraphExpansion { entities, depth });
            context.plan = "graph".into();
        }
        search => {
            let (text, vector, mut filter, mode, fusion) = search_params(search)?;
            only_selected |= constrained(&filter);
            filter.labels.push(CHUNK_LABEL.into());
            let rank_window = (limits.max_records + 1).max(16);
            let payload = SearchRequest::Query {
                query: Box::new(SearchQuery {
                    valid_at,
                    vector,
                    text,
                    mode,
                    fusion,
                    min_recall: None,
                    require_complete: false,
                    vector_weight: 1.,
                    text_weight: 1.,
                    filter,
                    eligibility,
                    voice_fence: None,
                    limit: limits.max_records + 1,
                    offset: 0,
                    rank_window,
                    ef: rank_window.max(96),
                    disk_probes: None,
                    max_scan: 16_384,
                    timeout_ms: remaining_ms(deadline)?,
                    max_result_bytes: 128 << 10,
                    expected_watermark: Some(context.watermark.clone()),
                }),
            };
            let ranked = tenant.search(collection.to_owned(), payload).await;
            if matches!(ranked, Err(Error::ResyncRequired)) {
                crate::PermitTiming::record_knowledge(|| {
                    crate::permit_timing::KnowledgeTraceEvent::RankingResync
                });
            }
            let SearchResult::Matches {
                hits,
                plan,
                plan_details,
                eligible,
                approximate,
                incomplete,
                graph,
                ..
            } = ranked?
            else {
                return Err(Error::Layout("unexpected knowledge ranking result".into()));
            };
            if incomplete {
                mark(&mut context, "ranking_window");
            }
            if hits.len() > limits.max_records {
                mark(&mut context, "record_limit");
            }
            selected.extend(
                hits.into_iter()
                    .take(limits.max_records)
                    .map(|hit| (hit.id.clone(), Some(hit))),
            );
            if let Some(GraphData::Paths { paths: graph_paths }) = graph.map(|graph| *graph) {
                paths.extend(graph_paths);
            }
            context.approximate = approximate;
            context.plan = plan;
            context.plan_details = Some(plan_details);
            context.eligible = Some(eligible);
        }
    }
    if let Some(request) = conversation {
        let fence = voice_fence.expect("validated conversation fence");
        join_conversation(tenant, &mut context, &limits, fence, request).await?;
    }
    let admit: BTreeSet<_> = selected.iter().map(|(id, _)| id.clone()).collect();
    let mut cache = BTreeMap::new();
    for (id, ranking) in selected {
        let Some((mut evidence, edges)) = lookup(&store, &id, valid_at).await? else {
            mark(&mut context, "unverified_source");
            continue;
        };
        evidence.ranking = ranking;
        cache.insert(id.clone(), Some((evidence.clone(), edges)));
        if !push_evidence(&mut context, &limits, evidence)? {
            mark(&mut context, "context_budget");
        }
    }
    for expansion in graph_expansion.into_iter().chain(expansion) {
        expansion.validate()?;
        paths.extend(
            expand(
                tenant,
                collection,
                valid_at,
                expansion,
                deadline,
                &mut context,
            )
            .await?,
        );
    }
    let mut seen = BTreeSet::new();
    for path in paths {
        let id = path
            .edges
            .iter()
            .map(|record| record.edge.id.as_str())
            .collect::<Vec<_>>();
        if !seen.insert(id.join("/")) {
            continue;
        }
        let citations: BTreeSet<_> = path
            .edges
            .iter()
            .map(|edge| edge.edge.fact.evidence.as_str())
            .collect();
        if citations.is_empty()
            || (only_selected && citations.iter().any(|id| !admit.contains(*id)))
        {
            mark(&mut context, "unverified_or_excluded_path");
            continue;
        }
        let mut new = vec![];
        let mut safe = true;
        for id in citations {
            if !cache.contains_key(id) {
                let evidence = lookup(&store, id, valid_at).await?;
                cache.insert(id.to_owned(), evidence);
            }
            if let Some((anchor, edges)) = cache.get(id).and_then(Option::as_ref)
                && path
                    .edges
                    .iter()
                    .filter(|edge| edge.edge.fact.evidence == id)
                    .all(|edge| edges.contains(&edge.edge.id))
            {
                if !context.evidence.iter().any(|e| e.chunk_id == id) {
                    new.push(anchor.clone());
                }
            } else {
                safe = false;
                break;
            }
        }
        if !safe {
            mark(&mut context, "unverified_or_excluded_path");
            continue;
        }
        let before = context.evidence.len();
        context.evidence.extend(new);
        context.paths.push(path);
        if !fits(&mut context, &limits)? {
            context.evidence.truncate(before);
            context.paths.pop();
            mark(&mut context, "context_budget");
        }
    }
    context.conflicts = conflicts(&context.paths);
    if !fits(&mut context, &limits)? {
        // Keep the conflicting evidence in its accepted paths and return an
        // explicit limit if its duplicate summary alone exceeds the budget.
        context.conflicts.clear();
        mark(&mut context, "conflict_summary_budget");
    }
    while !fits(&mut context, &limits)? {
        if context.paths.pop().is_none() && context.evidence.pop().is_none() {
            return Err(Error::Overloaded);
        }
        context.conflicts = conflicts(&context.paths);
    }
    #[cfg(test)]
    trace_tests::before_final_watermark().await;
    let watermark = store.watermark().await?.source_watermark;
    crate::PermitTiming::record_knowledge(|| {
        crate::permit_timing::KnowledgeTraceEvent::ContextFinal {
            watermark: watermark.clone(),
        }
    });
    if watermark != context.watermark {
        return Err(Error::ResyncRequired);
    }
    Ok(context)
}

#[cfg(test)]
mod trace_tests;

type SearchParameters = (
    Option<TextQuery>,
    Option<GraphVectorQuery>,
    SearchFilter,
    SearchMode,
    Fusion,
);
fn search_params(mode: RetrievalMode) -> Result<SearchParameters> {
    let routed = match mode {
        RetrievalMode::Identifier { id } => (
            Some(TextQuery {
                text: id,
                mode: TextMode::Identifier,
            }),
            None,
            SearchFilter::default(),
            SearchMode::Exact,
            Fusion::Rrf,
        ),
        RetrievalMode::Lexical { text, filter } => {
            (Some(text), None, filter, SearchMode::Exact, Fusion::Rrf)
        }
        RetrievalMode::Vector {
            vector,
            filter,
            mode_hint,
        } => (None, Some(vector), filter, mode_hint, Fusion::Rrf),
        RetrievalMode::Hybrid {
            text,
            vector,
            filter,
            mode_hint,
            fusion,
        } => (Some(text), Some(vector), filter, mode_hint, fusion),
        _ => {
            return Err(Error::Invalid(
                "expected a search-based knowledge retrieval mode",
            ));
        }
    };
    Ok(routed)
}

async fn expand(
    tenant: &Tenant<'_>,
    collection: &str,
    valid_at: i64,
    expansion: GraphExpansion,
    deadline: tokio::time::Instant,
    context: &mut EvidenceContext,
) -> Result<Vec<GraphPath>> {
    use std::collections::VecDeque;
    const MAX_TRAVERSALS: usize = 32;
    const MAX_RETURNED_PATHS: usize = 64;
    let mut frontier = VecDeque::new();
    let mut visited = BTreeSet::new();
    for entity in expansion.entities {
        let id = entity_id(&entity);
        if visited.insert(id.clone()) {
            frontier.push_back(GraphPath {
                nodes: vec![id],
                edges: vec![],
            });
        }
    }
    let mut paths = vec![];
    let mut queries = 0;
    while let Some(trail) = frontier.pop_front() {
        for direction in [Direction::Incoming, Direction::Outgoing] {
            if queries == MAX_TRAVERSALS {
                mark(context, "graph_work_limit");
                return Ok(paths);
            }
            queries += 1;
            let GraphData::Paths { paths: found } = tenant
                .graph_query_detailed(
                    collection.to_owned(),
                    GraphQuery {
                        valid_at,
                        recorded_at: None,
                        limits: graph_limits(deadline)?,
                        operation: GraphOperation::Neighbors {
                            start: trail.nodes.last().expect("a path has a root").clone(),
                            step: GraphStep {
                                direction,
                                relationship: None,
                                target: NodeFilter::default(),
                                edge_properties: BTreeMap::new(),
                            },
                            limit: MAX_PATHS_PER_TRAVERSAL,
                        },
                    },
                )
                .await?
                .data
            else {
                return Err(Error::Layout("unexpected knowledge graph result".into()));
            };
            if found.len() == MAX_PATHS_PER_TRAVERSAL {
                mark(context, "path_limit");
            }
            for mut step in found {
                let target = step.nodes.pop().expect("a neighbor has a target");
                if trail.nodes.contains(&target) {
                    continue;
                }
                let mut path = trail.clone();
                path.nodes.push(target.clone());
                path.edges.append(&mut step.edges);
                if path.edges.len() < expansion.depth && visited.insert(target) {
                    frontier.push_back(path.clone());
                }
                paths.push(path);
                if paths.len() == MAX_RETURNED_PATHS {
                    mark(context, "path_limit");
                    return Ok(paths);
                }
            }
        }
    }
    Ok(paths)
}

async fn lookup(
    store: &Store<'_, '_>,
    id: &str,
    at: i64,
) -> Result<Option<(EvidenceQuote, Vec<String>)>> {
    if !id
        .strip_prefix(MANAGED_KNOWLEDGE_PREFIX)
        .is_some_and(|suffix| suffix.starts_with("chunk."))
    {
        return Ok(None);
    }
    let Some(chunk) = store.stored_chunk(id).await? else {
        return Ok(None);
    };
    let Some((source, edges)) = store.source_state(&chunk.source_id).await? else {
        return Ok(None);
    };
    if source.version != chunk.version
        || source.job_id != chunk.job_id
        || source
            .chunk_ids
            .get(usize::from(chunk.part))
            .is_none_or(|verified| verified != id)
        || source.valid_from > at
        || source.valid_until.is_some_and(|until| at >= until)
    {
        return Ok(None);
    }
    Ok(Some((
        EvidenceQuote {
            source_id: chunk.source_id,
            version: source.version,
            title: source.title,
            locator: source.locator,
            chunk_id: id.to_owned(),
            part: chunk.part,
            quote: chunk.data.text,
            record: chunk.data.properties,
            derived_summary: chunk.data.summary,
            valid_from: source.valid_from,
            valid_until: source.valid_until,
            extractor: source.extractor,
            embedding_model: chunk.data.embedding.as_ref().and(source.embedding_model),
            ranking: None,
        },
        edges,
    )))
}

async fn join_conversation(
    tenant: &Tenant<'_>,
    context: &mut EvidenceContext,
    limits: &ContextLimits,
    fence: SessionFence,
    request: ConversationInput,
) -> Result<()> {
    if !(1..=65_536).contains(&request.budget_bytes) {
        return Err(Error::Invalid(
            "conversation budget must be 1 to 65536 text bytes",
        ));
    }
    let budget = request
        .budget_bytes
        .min(limits.max_bytes.min(limits.max_tokens) / 2);
    let crate::VoiceResult::Context(mut conversation) = tenant
        .voice_action(crate::VoiceAction::Context {
            session_id: fence.session_id.clone(),
            query_embedding: request.query_embedding,
            budget_bytes: budget,
        })
        .await?
    else {
        return Err(Error::Layout(
            "unexpected knowledge conversation result".into(),
        ));
    };
    if conversation.fence != fence {
        return Err(Error::StaleFence);
    }
    let reserve = (limits.max_records / 2).max(1);
    while voice_records(&conversation) > reserve {
        trim_voice(&mut conversation);
    }
    if conversation.truncated {
        mark(context, "conversation_truncated");
    }
    context.conversation = Some(conversation);
    while !fits(context, limits)? {
        mark(context, "context_budget");
        let conversation = context
            .conversation
            .as_mut()
            .expect("conversation is present");
        if voice_records(conversation) == 0 {
            context.conversation = None;
            break;
        }
        trim_voice(conversation);
    }
    Ok(())
}

fn voice_records(conversation: &crate::VoiceContext) -> usize {
    conversation.turns.len() + conversation.memories.len()
}

fn trim_voice(conversation: &mut crate::VoiceContext) {
    conversation.truncated = true;
    let discarded = if let Some(memory) = conversation.memories.pop() {
        memory.text.len()
    } else {
        let earliest = conversation.turns.remove(0);
        earliest.transcript.len() + earliest.heard_text.len()
    };
    conversation.included_text_bytes = conversation.included_text_bytes.saturating_sub(discarded);
}

pub(super) fn fits(context: &mut EvidenceContext, limits: &ContextLimits) -> Result<bool> {
    // A byte-per-token upper estimate for byte-based encoders includes metadata
    // and path evidence. Sources always weigh at least their UTF-8 byte count.
    let bytes = loop {
        let bytes = encoded_size(context)?;
        if bytes == context.estimated_tokens {
            break bytes;
        }
        context.estimated_tokens = bytes;
    };
    let records = context.evidence.len() + context.conversation.as_ref().map_or(0, voice_records);
    Ok(records <= limits.max_records && bytes <= limits.max_bytes && bytes <= limits.max_tokens)
}

fn push_evidence(
    context: &mut EvidenceContext,
    limits: &ContextLimits,
    evidence: EvidenceQuote,
) -> Result<bool> {
    context.evidence.push(evidence);
    if fits(context, limits)? {
        return Ok(true);
    }
    context.evidence.pop();
    Ok(false)
}

fn conflicts(paths: &[GraphPath]) -> Vec<Conflict> {
    type Claims<'a> = BTreeMap<(&'a str, &'a str, &'a str), BTreeMap<String, BTreeSet<String>>>;
    let mut claims = Claims::new();
    for record in paths.iter().flat_map(|path| &path.edges) {
        let edge = &record.edge;
        if edge.relationship == "MENTIONS" {
            continue;
        }
        let mut properties = record.properties.clone();
        if let Some(fields) = properties.as_object_mut() {
            fields.remove("classification");
        }
        claims
            .entry((&edge.from, &edge.to, &edge.relationship))
            .or_default()
            .entry(properties.to_string())
            .or_default()
            .insert(edge.fact.evidence.clone());
    }
    claims
        .into_iter()
        .filter(|(_, evidence)| evidence.len() > 1)
        .map(|((from, to, relationship), versions)| Conflict {
            from: from.into(),
            to: to.into(),
            relationship: relationship.into(),
            evidence: versions
                .into_values()
                .flatten()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
        })
        .collect()
}
