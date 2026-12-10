use super::diagnostic::millis;
use super::store::{
    SourceReads, State, validate_embedding, validate_page_limit, validate_properties,
};
use super::*;
use crate::agent_retention::now_ms;
use crate::retrieval_text::{TextIndex, TextMode, TextQuery};
use std::time::Instant;

const TEXT_INDEX_BYTES: usize = 1 << 20;
const TEXT_SCRATCH_BYTES: usize = 256 << 10;

pub(super) fn tokens(text: &str) -> BTreeSet<String> {
    text.split(|ch: char| !ch.is_alphanumeric())
        .filter(|token| !token.is_empty())
        .map(str::to_lowercase)
        .collect()
}

fn precedence(item: &RecallRecord) -> (MemoryClassification, i64, MemoryPolarity) {
    let record = &item.record;
    (
        record.classification,
        record.recorded_at_ms,
        record.polarity,
    )
}

fn envelope_bytes(context: &MemoryContext) -> Result<usize> {
    Ok(encoded_size(context)? + ",\"kind\":\"context\"".len())
}

fn fit(context: &mut MemoryContext, query: &MemoryRecall) -> Result<bool> {
    // The byte-to-token ratio is an estimate, independent of any model vocabulary.
    for _ in 0..3 {
        context.context_bytes = envelope_bytes(context)?;
        context.estimated_tokens = context.context_bytes.div_ceil(3);
    }
    Ok(context.context_bytes <= query.max_bytes && context.estimated_tokens <= query.max_tokens)
}

pub(crate) fn valid_query(query: &MemoryRecall) -> Result<()> {
    validate_page_limit(query.limit)?;
    for value in [&query.category, &query.key, &query.subject]
        .into_iter()
        .flatten()
    {
        validate_name(value)?;
    }
    validate_properties(&query.properties)?;
    if let Some(identities) = &query.identities {
        if identities.len() > MAX_PAGE as usize {
            return Err(Error::Invalid(
                "memory recall accepts at most 32 versioned identities",
            ));
        }
        for identity in identities {
            validate_name(&identity.id)?;
            if identity.version == 0 {
                return Err(Error::Invalid("memory revision version must be positive"));
            }
        }
    }
    if !(512..=65_536).contains(&query.max_bytes)
        || !(256..=65_536).contains(&query.max_tokens)
        || !(1..=2_000).contains(&query.timeout_ms)
        || query.valid_at_ms.is_some_and(|at| at < 0)
        || query.known_at_ms.is_some_and(|at| at < 0)
        || query
            .text
            .as_ref()
            .is_some_and(|text| text.is_empty() || text.len() > 512 || tokens(text).is_empty())
    {
        return Err(Error::Invalid(
            "invalid persistent memory query budget or filter",
        ));
    }
    if let Some(embedding) = &query.embedding {
        validate_embedding(embedding)?;
    }
    if let Some(fence) = &query.voice_fence {
        validate_fence(fence)?;
    }
    if let Some(voice) = &query.conversation
        && (query.voice_fence.is_none() || !(128..=16_384).contains(&voice.budget_bytes))
    {
        return Err(Error::Invalid(
            "conversation context needs a voice fence and bounded bytes",
        ));
    }
    Ok(())
}

async fn validate_voice(tenant: &Tenant<'_>, fence: Option<&SessionFence>) -> Result<()> {
    if let Some(fence) = fence
        && tenant.voice_session(fence.session_id.clone()).await?.fence != *fence
    {
        return Err(Error::StaleFence);
    }
    Ok(())
}

async fn attach_voice(
    tenant: &Tenant<'_>,
    context: &mut MemoryContext,
    query: &MemoryRecall,
) -> Result<()> {
    let Some(input) = &query.conversation else {
        return Ok(());
    };
    let fence = query.voice_fence.as_ref().expect("validated voice fence");
    let result = tenant
        .voice_action(VoiceAction::Context {
            session_id: fence.session_id.clone(),
            query_embedding: input.query_embedding.clone(),
            budget_bytes: input.budget_bytes.min(query.max_bytes / 2),
        })
        .await?;
    let VoiceResult::Context(voice) = result else {
        return Err(Error::Layout(
            "unexpected conversation context result".into(),
        ));
    };
    if voice.fence != *fence {
        return Err(Error::StaleFence);
    }

    context.complete &= !voice.truncated;
    context.conversation = Some(voice);
    while !fit(context, query)? {
        context.complete = false;
        let voice = context
            .conversation
            .as_mut()
            .expect("included voice context");
        if voice.memories.pop().is_none() && voice.turns.pop().is_none() {
            context.conversation = None;
            break;
        }
        voice.truncated = true;
        voice.included_text_bytes = voice
            .turns
            .iter()
            .map(|t| t.transcript.len() + t.heard_text.len())
            .sum::<usize>()
            + voice.memories.iter().map(|m| m.text.len()).sum::<usize>();
    }
    Ok(())
}

fn similarity(query: Option<&MemoryEmbedding>, item: Option<&MemoryEmbedding>) -> Option<f64> {
    let (left, right) = (query?, item?);
    (left.model == right.model
        && left.version == right.version
        && left.values.len() == right.values.len())
    .then(|| crate::memory::score(&left.values, &right.values, crate::Distance::Cosine))
}

fn revision(
    state: State,
    now: i64,
    valid_at: i64,
    known_at: i64,
) -> Option<(MemoryRecord, Option<MemoryEmbedding>)> {
    let current = state.current?;
    if !current.record.retained(now) {
        return None;
    }
    if current.record.recorded_at_ms <= known_at && current.record.valid_at(valid_at) {
        return Some((current.record, current.embedding));
    }
    // An expired or unsupported current version cannot make a prior value
    // current again. Prior versions answer historical valid or known time only.
    if valid_at >= current.record.valid_from_ms && known_at >= current.record.recorded_at_ms {
        return None;
    }
    state
        .history
        .into_iter()
        .rev()
        .find(|record| {
            record.retained(now)
                && record.valid_at(valid_at)
                && record.recorded_at_ms <= known_at
                && (valid_at < current.record.valid_from_ms
                    || record.superseded_at_ms.is_none_or(|until| known_at < until))
        })
        .map(|record| (record, None))
}

struct Candidate {
    hit: RecallRecord,
    matched: bool,
    historical: bool,
    forced_match: bool,
    lexical_enabled: bool,
    graph_supported: bool,
}

type SubjectKey = (Option<String>, String, String);
type Groups = BTreeMap<SubjectKey, Vec<Candidate>>;

fn rank_lexical(
    tenant: &Tenant<'_>,
    groups: &mut Groups,
    text: &str,
    deadline: Instant,
) -> Result<MemoryLexicalPlan> {
    let check = || {
        if Instant::now() >= deadline {
            return Err(Error::GraphOverload(crate::GraphOverloadReason::Deadline));
        }
        tenant.check_live()
    };
    let mut index = TextIndex::new(TEXT_INDEX_BYTES);
    let result = (|| {
        for candidate in groups.values().flatten().filter(|row| row.lexical_enabled) {
            let record = &candidate.hit.record;
            index.upsert_checked(&record.id, &record.text, &[], check)?;
        }
        index.search_bounded(
            &TextQuery {
                text: text.to_owned(),
                mode: TextMode::Terms,
            },
            MAX_SCAN as usize,
            TEXT_SCRATCH_BYTES,
            16_384,
            |_| true,
            check,
        )
    })();
    let scores: HashMap<_, _> = match result {
        Ok(hits) => hits.into_iter().map(|hit| (hit.id, hit.score)).collect(),
        Err(Error::Overloaded | Error::Invalid(_)) => return Ok(MemoryLexicalPlan::TokenOverlap),
        Err(error) => return Err(error),
    };
    for candidate in groups.values_mut().flatten() {
        let score = scores.get(&candidate.hit.record.id).copied();
        candidate.hit.bm25_score = score;
        candidate.matched =
            candidate.forced_match || score.is_some() || candidate.hit.similarity.is_some();
    }
    Ok(MemoryLexicalPlan::Bm25)
}

fn relevance(left: &RecallRecord, right: &RecallRecord) -> std::cmp::Ordering {
    left.bm25_score
        .unwrap_or(0.0)
        .total_cmp(&right.bm25_score.unwrap_or(0.0))
        .then_with(|| left.lexical_matches.cmp(&right.lexical_matches))
        .then_with(|| {
            left.similarity
                .unwrap_or(-2.0)
                .total_cmp(&right.similarity.unwrap_or(-2.0))
        })
}

struct EvidenceRanking {
    lexical_plan: MemoryLexicalPlan,
    max_lexical: f64,
}

impl EvidenceRanking {
    fn new(groups: &Groups, lexical_plan: MemoryLexicalPlan) -> Self {
        let mut rank = Self {
            lexical_plan,
            max_lexical: 1.0,
        };
        rank.max_lexical = groups
            .values()
            .flatten()
            .filter(|candidate| candidate.matched)
            .map(|candidate| rank.lexical(&candidate.hit))
            .fold(0.0, f64::max);
        rank
    }

    fn lexical(&self, hit: &RecallRecord) -> f64 {
        match self.lexical_plan {
            MemoryLexicalPlan::Bm25 => hit.bm25_score.unwrap_or(0.0),
            MemoryLexicalPlan::TokenOverlap => hit.lexical_matches as f64,
            MemoryLexicalPlan::None => 0.0,
        }
    }

    fn score(&self, candidate: &Candidate) -> f64 {
        let hit = &candidate.hit;
        let lexical = if self.max_lexical > 0.0 {
            self.lexical(hit) / self.max_lexical
        } else {
            0.0
        };
        let semantic = hit.similarity.unwrap_or(0.0).clamp(0.0, 1.0);
        let graph = f64::from(u8::from(candidate.graph_supported));
        let verified = f64::from(u8::from(
            hit.record.source_verification != SourceVerification::Supplied,
        ));
        0.40 * semantic + 0.25 * lexical + 0.25 * graph + 0.10 * verified
    }
}

fn candidate_order(left: &Candidate, right: &Candidate) -> std::cmp::Ordering {
    precedence(&right.hit)
        .cmp(&precedence(&left.hit))
        .then_with(|| relevance(&right.hit, &left.hit))
        .then_with(|| left.hit.record.id.cmp(&right.hit.record.id))
}

pub(super) fn same_context_fact(left: &MemoryRecord, right: &MemoryRecord) -> bool {
    left.subject == right.subject
        && left.category == right.category
        && left.key == right.key
        && left.text == right.text
        && left.polarity == right.polarity
        && left.classification == right.classification
        && left.properties == right.properties
        && left.related_entities == right.related_entities
        && left.valid_from_ms == right.valid_from_ms
        && left.valid_until_ms == right.valid_until_ms
        && left.retention_until_ms == right.retention_until_ms
        && left.source == right.source
}

fn distinct_facts(records: Vec<Candidate>) -> Vec<Candidate> {
    if records.len() < 2 {
        return records;
    }
    let mut distinct: Vec<Candidate> = Vec::with_capacity(records.len());
    for candidate in records {
        let Some(retained) = distinct
            .iter_mut()
            .find(|retained| same_context_fact(&retained.hit.record, &candidate.hit.record))
        else {
            distinct.push(candidate);
            continue;
        };
        // A duplicate can have a different embedding. Keep a representative
        // that matched the query rather than masking its eligible fact.
        let replace = candidate
            .matched
            .cmp(&retained.matched)
            .then_with(|| candidate_order(retained, &candidate))
            .is_gt();
        #[cfg(feature = "native-multimodel")]
        {
            let (alias, representative) = if replace {
                (&retained.hit.record, &candidate.hit.record)
            } else {
                (&candidate.hit.record, &retained.hit.record)
            };
            crate::graph_memory::record_recall_alias(alias, representative);
        }
        if replace {
            *retained = candidate;
        }
    }
    distinct.sort_by(candidate_order);
    distinct
}

async fn assemble(
    store: &Store<'_, '_>,
    query: &MemoryRecall,
    deadline: Instant,
    mut diagnostics: Option<&mut MemoryRecallDiagnostics>,
    projection: Option<Arc<TrackedPermit<tokio::sync::OwnedSemaphorePermit>>>,
) -> Result<PersistentMemoryResult> {
    let started = diagnostics.as_ref().map(|_| Instant::now());
    validate_voice(store.tenant, query.voice_fence.as_ref()).await?;
    let now = now_ms()?;
    let valid_at = query.valid_at_ms.unwrap_or(now);
    let known_at = query.known_at_ms.unwrap_or(now);
    let query_tokens = query.text.as_deref().map(tokens);
    let has_rank = query_tokens.is_some() || query.embedding.is_some();
    #[cfg(feature = "native-storage")]
    let _budget = store.tenant.reserve_native_request(
        (MAX_SCAN as usize + 1) * MAX_STATE_BYTES * 2
            + usize::from(query.text.is_some()) * (TEXT_INDEX_BYTES + TEXT_SCRATCH_BYTES),
    )?;
    let found = store
        .candidates(
            query,
            deadline,
            projection.clone(),
            diagnostics
                .as_deref_mut()
                .map(|report| &mut report.discovery),
        )
        .await?;
    let complete = found.complete;
    // An incomplete, unranked as-of query prefers retained revisions over
    // unrelated current statements that happen to share the same broad range.
    let prefer_history =
        !complete && !has_rank && (query.valid_at_ms.is_some() || query.known_at_ms.is_some());
    let mut sources = SourceReads::default();
    let mut context = MemoryContext {
        records: Vec::new(),
        conflicts: Vec::new(),
        complete,
        valid_at_ms: valid_at,
        known_at_ms: known_at,
        lexical_plan: MemoryLexicalPlan::None,
        estimated_tokens: 0,
        context_bytes: 0,
        conversation: None,
    };
    let mut groups = Groups::new();
    for row in found.rows.into_iter().take(MAX_SCAN as usize) {
        use ContextCandidateSource::{Graph, Lexical, Semantic, Structured};
        let mut membership = found.membership.get(&row.document.id).copied().unwrap_or(0);
        let started = diagnostics.as_ref().map(|_| Instant::now());
        let state: State = serde_json::from_value(row.document.body)?;
        if let (Some(report), Some(started)) = (diagnostics.as_deref_mut(), started) {
            report.decode_ms += millis(started);
        }
        let eligibility = diagnostics.as_ref().map(|_| Instant::now());
        let current_version = state.current.as_ref().map(|current| current.record.version);
        let Some((mut record, embedding)) = revision(state, now, valid_at, known_at) else {
            if let (Some(report), Some(t)) = (diagnostics.as_deref_mut(), eligibility) {
                report.revision_rejected += 1;
                report.eligibility_ms += millis(t);
            }
            continue;
        };
        if let Some(plan) = &store.context_plan
            && membership & Graph.bit() != 0
            && !plan
                .graph_candidates(query)
                .iter()
                .any(|reference| reference.id == record.id && reference.version == record.version)
        {
            membership &= !Graph.bit();
        }
        if query
            .category
            .as_ref()
            .is_some_and(|category| *category != record.category)
            || query.key.as_ref().is_some_and(|key| *key != record.key)
            || query
                .subject
                .as_ref()
                .is_some_and(|subject| record.subject.as_ref() != Some(subject))
            || query
                .properties
                .iter()
                .any(|(name, value)| record.properties.get(name) != Some(value))
            || query.identities.as_ref().is_some_and(|identities| {
                !identities
                    .iter()
                    .any(|identity| identity.id == record.id && identity.version == record.version)
            })
            || (store.context_plan.is_some() && membership == 0)
        {
            if let (Some(report), Some(t)) = (diagnostics.as_deref_mut(), eligibility) {
                report.filter_rejected += 1;
                report.eligibility_ms += millis(t);
            }
            continue;
        }
        if let (Some(report), Some(t)) = (diagnostics.as_deref_mut(), eligibility) {
            report.eligibility_ms += millis(t);
        }
        let evidence = diagnostics.as_ref().map(|_| Instant::now());
        let verification = store
            .verify_read(&record.source, Some(valid_at), &mut sources)
            .await?;
        if let (Some(report), Some(t)) = (diagnostics.as_deref_mut(), evidence) {
            report.evidence_ms += millis(t);
            report.source_rejected += usize::from(verification.is_none());
        }
        let Some(verification) = verification else {
            continue;
        };
        record.source_verification = verification;
        let lexical_enabled = store.context_plan.is_none() || membership & Lexical.bit() != 0;
        let semantic_enabled = store.context_plan.is_none() || membership & Semantic.bit() != 0;
        let forced_match = membership & (Graph.bit() | Structured.bit()) != 0;
        let lexical_matches = if lexical_enabled {
            query_tokens.as_ref().map_or(0, |tokens_| {
                tokens(&record.text).intersection(tokens_).count()
            })
        } else {
            0
        };
        let similarity_started = diagnostics.as_ref().map(|_| Instant::now());
        let similarity = if semantic_enabled {
            similarity(query.embedding.as_ref(), embedding.as_ref())
        } else {
            None
        };
        let matched = forced_match || !has_rank || lexical_matches > 0 || similarity.is_some();
        if let (Some(report), Some(t)) = (diagnostics.as_deref_mut(), similarity_started) {
            report.similarity_ms += millis(t);
            report.candidates.push(MemoryCandidateDiagnostic {
                id: record.id.clone(),
                version: record.version,
                similarity,
                fate: if matched { "ranked" } else { "no_signal" },
            });
            for source in &mut report.discovery.context_sources {
                source.eligible_candidates += usize::from(membership & source.source.bit() != 0);
            }
        }
        let historical = current_version != Some(record.version);
        let group = groups
            .entry((
                record.subject.clone(),
                record.category.clone(),
                record.key.clone(),
            ))
            .or_default();
        group.push(Candidate {
            hit: RecallRecord {
                record,
                lexical_matches,
                bm25_score: None,
                similarity,
            },
            matched,
            historical,
            forced_match,
            lexical_enabled,
            graph_supported: membership & Graph.bit() != 0,
        });
    }

    let ranking = diagnostics.as_ref().map(|_| Instant::now());
    if let Some(text) = &query.text {
        context.lexical_plan = rank_lexical(store.tenant, &mut groups, text, deadline)?;
    }

    // Reorder fact groups before selection consumes the response budget.
    // Revisions, conflicts and deduplication still use existing precedence.
    let evidence_rank = match store.context_plan.as_ref().and_then(|plan| plan.ranking) {
        Some(IntelligentContextRanking::EvidenceBalanced) => {
            Some(EvidenceRanking::new(&groups, context.lexical_plan))
        }
        None => None,
    };
    let score = |candidate: &Candidate| {
        evidence_rank
            .as_ref()
            .map_or(0.0, |rank| rank.score(candidate))
    };
    let mut groups: Vec<_> = groups
        .into_iter()
        .filter_map(|(key, group)| {
            let best = group
                .iter()
                .filter(|candidate| candidate.matched)
                .max_by(|a, b| {
                    (prefer_history && a.historical)
                        .cmp(&(prefer_history && b.historical))
                        .then_with(|| score(a).total_cmp(&score(b)))
                        .then_with(|| relevance(&a.hit, &b.hit))
                })?;
            let historical = prefer_history && best.historical;
            let hit = best.hit.clone();
            let weighted_score = score(best);
            Some((key, group, hit, historical, weighted_score))
        })
        .collect();
    groups.sort_by(|a, b| {
        b.3.cmp(&a.3)
            .then_with(|| b.4.total_cmp(&a.4))
            .then_with(|| relevance(&b.2, &a.2))
            .then_with(|| precedence(&b.2).cmp(&precedence(&a.2)))
            .then_with(|| a.0.cmp(&b.0))
    });
    if let (Some(report), Some(t)) = (diagnostics.as_deref_mut(), ranking) {
        report.ranking_ms += millis(t);
    }

    let response = diagnostics.as_ref().map(|_| Instant::now());
    attach_voice(store.tenant, &mut context, query).await?;
    for ((subject, category, key), records, _, _, _) in groups {
        let prior = diagnostics.as_ref().map(|_| {
            records
                .iter()
                .map(|item| (item.hit.record.id.clone(), item.hit.record.version))
                .collect::<Vec<_>>()
        });
        let records = distinct_facts(records);
        if let (Some(report), Some(prior)) = (diagnostics.as_deref_mut(), prior)
            && prior.len() != records.len()
        {
            for (id, version) in prior {
                if !records
                    .iter()
                    .any(|item| item.hit.record.id == id && item.hit.record.version == version)
                    && let Some(trace) = report
                        .candidates
                        .iter_mut()
                        .find(|trace| trace.id == id && trace.version == version)
                {
                    trace.fate = "deduplicated";
                }
            }
        }
        let preferred = &records[0].hit.record;
        let conflicting = records
            .iter()
            .any(|item| item.hit.record.polarity == MemoryPolarity::Positive)
            && records
                .iter()
                .any(|item| item.hit.record.polarity == MemoryPolarity::Negative);
        let conflict = conflicting.then(|| MemoryConflict {
            subject,
            category,
            key,
            preferred_id: preferred.id.clone(),
            competing_ids: records
                .iter()
                .skip(1)
                .filter(|item| {
                    item.hit.record.polarity != MemoryPolarity::Neutral
                        && item.hit.record.polarity != preferred.polarity
                })
                .map(|item| item.hit.record.id.clone())
                .collect(),
        });
        for (position, item) in records.into_iter().enumerate() {
            let include = item.matched
                || position == 0
                || (conflicting && item.hit.record.polarity != MemoryPolarity::Neutral);
            if !include {
                continue;
            }
            if context.records.len() == query.limit as usize {
                context.complete = false;
                break;
            }
            context.records.push(item.hit);
            if !fit(&mut context, query)? {
                context.records.pop();
                context.complete = false;
                break;
            }
        }
        if let Some(conflict) = conflict
            && !conflict.competing_ids.is_empty()
        {
            context.conflicts.push(conflict);
            if !fit(&mut context, query)? {
                context.conflicts.pop();
                context.complete = false;
            }
        }
    }
    while !fit(&mut context, query)? {
        context.complete = false;
        if context.conflicts.pop().is_none() && context.records.pop().is_none() {
            context.conversation = None;
        }
    }
    if let Some(report) = diagnostics.as_deref_mut()
        && store
            .context_plan
            .as_ref()
            .is_some_and(|plan| plan.graph.is_some())
    {
        report.context_source_epoch = sources.event_head.clone();
    }
    store.check_sources(sources).await?;
    validate_voice(store.tenant, query.voice_fence.as_ref()).await?;
    if let (Some(report), Some(started), Some(response)) = (diagnostics, started, response) {
        report.response_ms = millis(response);
        report.assemble_ms = millis(started);
        for item in &mut report.candidates {
            if context
                .records
                .iter()
                .any(|hit| hit.record.id == item.id && hit.record.version == item.version)
            {
                item.fate = "emitted";
            } else if item.fate == "ranked" {
                item.fate = "response_limited";
            }
        }
    }
    Ok(PersistentMemoryResult::Context { context })
}

pub(super) async fn run(
    store: &Store<'_, '_>,
    query: MemoryRecall,
    diagnostics: Option<&mut MemoryRecallDiagnostics>,
    projection: Option<Arc<TrackedPermit<tokio::sync::OwnedSemaphorePermit>>>,
) -> Result<PersistentMemoryResult> {
    valid_query(&query)?;
    let duration = Duration::from_millis(query.timeout_ms);
    tokio::time::timeout(
        duration,
        assemble(
            store,
            &query,
            Instant::now() + duration,
            diagnostics,
            projection,
        ),
    )
    .await
    .map_err(|_| Error::GraphOverload(crate::GraphOverloadReason::Deadline))?
}
