use super::catalog::{Catalog, Item};
use super::*;
use crate::retrieval_text::TextMode;
use crate::{
    GraphData, GraphOperation, GraphQuery, graph_query::GraphControl, graph_store::GraphSnapshot,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

impl SearchQuery {
    pub(super) fn validate(&self) -> Result<()> {
        let name = crate::native_adapter::models::name;
        if [self.text_weight, self.vector_weight]
            .iter()
            .any(|x| !x.is_finite() || *x <= 0. || *x > 100.)
            || self
                .min_recall
                .is_some_and(|floor| !(0.0 < floor && floor <= 1.0))
            || !(1..=1_000_000).contains(&self.max_scan)
            || self.vector.is_none() && self.text.is_none()
            || !(1..=100).contains(&self.limit)
            || self.offset.saturating_add(self.limit) > self.rank_window
            || !(1..=256).contains(&self.rank_window)
            || !(self.rank_window..=4096).contains(&self.ef)
            || self.disk_probes.is_some_and(|n| !(1..=128).contains(&n))
            || !(1..=2000).contains(&self.timeout_ms)
            || !(256..=256 << 10).contains(&self.max_result_bytes)
        {
            return Err(Error::Invalid("invalid retrieval plan or bounds"));
        }
        if let Some(q) = &self.text {
            q.scratch_bytes(self.rank_window)?;
        }
        if let Some(q) = &self.vector {
            name(&q.model)?;
            name(&q.model_version)?;
            crate::retrieval_vector::validate_values(&q.embedding, q.embedding.len(), q.distance)?;
        }
        if self
            .expected_watermark
            .as_ref()
            .is_some_and(|s| s.len() > 64)
            || self.filter.ids.as_ref().is_some_and(|ids| ids.len() > 4096)
            || self.filter.labels.len() > 16
            || self.filter.equal.len() + self.filter.exclude.len() + self.filter.ranges.len() > 32
        {
            return Err(Error::Invalid("retrieval filter exceeds limits"));
        }
        for id in self.filter.ids.iter().flatten().chain(&self.filter.labels) {
            name(id)?;
        }
        for (k, v) in self.filter.equal.iter().chain(&self.filter.exclude) {
            name(k)?;
            if v.is_array() || v.is_object() || v.as_str().is_some_and(|v| v.len() > 256) {
                return Err(Error::Invalid("typed scalar required"));
            }
        }
        for r in &self.filter.ranges {
            name(&r.field)?;
            if r.min.is_none() && r.max.is_none()
                || r.min
                    .as_ref()
                    .zip(r.max.as_ref())
                    .is_some_and(|(min, max)| compare(min, max).is_gt())
            {
                return Err(Error::Invalid("invalid numeric range"));
            }
        }
        if let Some(g) = self.graph_query() {
            g.validate()?;
        }
        Ok(())
    }
    fn graph_query(&self) -> Option<GraphQuery> {
        let operation = match self.eligibility.as_ref()? {
            Eligibility::Neighbors { start, step } => GraphOperation::Neighbors {
                start: start.clone(),
                step: step.clone(),
                limit: 100,
            },
            Eligibility::Products {
                customer,
                candidates,
                constraints,
            } => GraphOperation::ProductContext {
                customer: customer.clone(),
                candidates: candidates.clone(),
                constraints: constraints.clone(),
                policy: Default::default(),
                ranking: None,
                voice_fence: None,
                limit: 100,
            },
        };
        Some(GraphQuery {
            valid_at: self.valid_at,
            recorded_at: None,
            operation,
            limits: crate::GraphLimits {
                timeout_ms: self.timeout_ms,
                max_result_bytes: self.max_result_bytes,
                ..Default::default()
            },
        })
    }
}
fn eligible(q: &SearchQuery, item: &Item) -> bool {
    let f = &q.filter;
    item.from.is_none_or(|t| t <= q.valid_at)
        && item.until.is_none_or(|t| q.valid_at < t)
        && f.labels.iter().all(|l| item.labels.contains(l))
        && f.equal.iter().all(|(k, v)| item.property(k) == Some(v))
        && f.exclude.iter().all(|(k, v)| item.property(k) != Some(v))
        && f.ranges.iter().all(|r| {
            item.property(&r.field)
                .and_then(Value::as_number)
                .is_some_and(|v| {
                    r.min.as_ref().is_none_or(|min| !compare(v, min).is_lt())
                        && r.max.as_ref().is_none_or(|max| !compare(v, max).is_gt())
                })
        })
}
#[derive(Default)]
struct Scores {
    v: Option<(usize, f64)>,
    t: Option<(usize, f64)>,
    score: f64,
}
fn normalized(value: f64, bounds: Option<(f64, f64)>) -> f64 {
    match bounds {
        Some((high, low)) if high > low => (value - low) / (high - low),
        _ => 1.,
    }
}

fn compare(a: &serde_json::Number, b: &serde_json::Number) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    fn integer(n: &serde_json::Number) -> Option<i128> {
        n.as_i64()
            .map(i128::from)
            .or_else(|| n.as_u64().map(i128::from))
    }
    fn int_float(i: i128, f: f64) -> Ordering {
        if f >= 2f64.powi(64) {
            return Ordering::Less;
        }
        if f < -(2f64.powi(63)) {
            return Ordering::Greater;
        }
        let whole = f.trunc() as i128;
        i.cmp(&whole).then_with(|| {
            if f.fract() > 0. {
                Ordering::Less
            } else if f.fract() < 0. {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        })
    }
    match (integer(a), integer(b)) {
        (Some(i), Some(j)) => i.cmp(&j),
        (Some(i), None) => int_float(i, b.as_f64().unwrap()),
        (None, Some(j)) => int_float(j, a.as_f64().unwrap()).reverse(),
        _ => a
            .as_f64()
            .unwrap()
            .partial_cmp(&b.as_f64().unwrap())
            .unwrap(),
    }
}
fn eligibility(
    v: &dyn GraphSnapshot,
    q: &SearchQuery,
    ctl: &GraphControl,
) -> Result<(Option<GraphData>, Option<BTreeSet<String>>)> {
    let graph = q
        .graph_query()
        .map(|plan| crate::graph_query::execute(v, &plan, ctl).map(|x| x.data))
        .transpose()?;
    let graph_ids = match graph.as_ref() {
        Some(GraphData::Paths { paths }) => Some((
            paths.len(),
            paths
                .iter()
                .filter_map(|p| p.nodes.last().cloned())
                .collect::<BTreeSet<_>>(),
        )),
        Some(GraphData::Context { products, .. }) => Some((
            products.len(),
            products.iter().map(|p| p.product.node.id.clone()).collect(),
        )),
        Some(_) => return Err(Error::Invalid("unsupported retrieval eligibility result")),
        None => None,
    };
    if graph_ids
        .as_ref()
        .is_some_and(|(obtained, _)| *obtained == 100)
    {
        return Err(Error::Overloaded);
    }
    Ok((graph, graph_ids.map(|(_, ids)| ids)))
}
/// Compare vector scoring work with the effort and adjacency of the ANN probe.
fn vector_plan(
    q: &SearchQuery,
    source: CandidateSource,
    eligible: usize,
    live: usize,
    dimensions: usize,
    connectivity: usize,
    remaining_us: u128,
) -> (SearchMode, PlanReason) {
    let exact = |reason| (SearchMode::Exact, reason);
    let ann = |reason| (SearchMode::Hnsw, reason);
    if q.require_complete {
        return exact(PlanReason::CompleteRequired);
    }
    if q.min_recall.is_some() {
        return exact(PlanReason::RecallRequired);
    }
    if matches!(q.mode, SearchMode::Exact) {
        return exact(PlanReason::ExactRequested);
    }
    if eligible <= q.rank_window || source == CandidateSource::Graph {
        return exact(PlanReason::SmallCandidateSet);
    }
    if matches!(q.mode, SearchMode::Hnsw) {
        return ann(PlanReason::ExplicitAnn);
    }
    if eligible <= 128 {
        return exact(PlanReason::SmallCandidateSet);
    }
    if eligible * 10 <= live {
        return exact(PlanReason::SelectiveFilter);
    }
    let exact_work = (eligible as u128) * (dimensions as u128);
    // The proxy estimates work from configured effort and connectivity. Graph traversal
    // often visits fewer distinct neighbors because connecting edges overlap.
    let graph_candidates = live.min(q.ef.saturating_mul(connectivity).max(q.rank_window));
    let graph_work = (graph_candidates as u128) * (dimensions as u128);
    // Tight deadlines favor less virtual work but never overrule a hard policy.
    // This estimate is an ordering heuristic. GraphControl enforces the deadline.
    let possible_components = remaining_us.saturating_mul(500);
    if graph_work < possible_components && possible_components < exact_work {
        return ann(PlanReason::DeadlinePreference);
    }
    if exact_work <= graph_work.saturating_mul(2) {
        return exact(PlanReason::ExactLowerCost);
    }
    ann(PlanReason::AnnLowerCost)
}

pub(super) fn rank(
    v: &dyn GraphSnapshot,
    index: &Catalog,
    q: &SearchQuery,
    ctl: &GraphControl,
    fallback: Option<SearchFallback>,
) -> Result<SearchResult> {
    let (graph, graph_ids) = eligibility(v, q, ctl)?;
    // Explicit and graph-selected IDs have indexed point lookup. Broad scans visit
    // collection metadata first and only score qualifying vector slices.
    let ids = q
        .filter
        .ids
        .as_ref()
        .map(|a| a.iter().map(String::as_str).collect::<BTreeSet<_>>());
    let f = &q.filter;
    let unrestricted = ids.is_none()
        && graph_ids.is_none()
        && f.labels.is_empty()
        && f.equal.is_empty()
        && f.exclude.is_empty()
        && f.ranges.is_empty()
        && index.latest_start <= q.valid_at
        && index.earliest_end.is_none_or(|e| q.valid_at < e);
    let allowed = |row: &Item| {
        unrestricted
            || (ids.as_ref().is_none_or(|ids| ids.contains(row.id.as_str()))
                && graph_ids.as_ref().is_none_or(|ids| ids.contains(&row.id))
                && eligible(q, row))
    };
    let identifier = q.vector.is_none()
        && q.text
            .as_ref()
            .is_some_and(|txt| txt.mode == TextMode::Identifier);
    let mut source = CandidateSource::Collection;
    let mut slots = Vec::new();
    let mut eligible_count = 0;
    let mut vector_count = 0;
    if identifier {
        // The lexical exact-key dictionary already enumerates this request's
        // complete candidate set. Its loop below rechecks every hard constraint.
        source = CandidateSource::Identifier;
    } else if unrestricted {
        eligible_count = index.rows.len();
    } else {
        // Probe the existing graph property or label index first. If the probe overflows,
        // the full bounded metadata scan determines eligibility before any scoring.
        let seek = if ids.is_none()
            && graph_ids.is_none()
            && matches!(index.stamp.definition.source, SearchSource::Nodes)
        {
            v.read_allowance(SCRATCH);
            let property = f
                .equal
                .iter()
                .find(|(_, value)| crate::graph_store::can_probe_property_equality(value));
            let probe = if let Some((key, value)) = property {
                Some(v.nodes_by_property(key, value, None, 65)?)
            } else if let Some(label) = f.labels.first() {
                Some(v.nodes_by_label(label, None, 65)?)
            } else {
                None
            };
            probe.filter(|p| p.len() < 65)
        } else {
            None
        };
        source = if ids.is_some() {
            CandidateSource::ExplicitIds
        } else if graph_ids.is_some() {
            CandidateSource::Graph
        } else if seek.is_some() {
            CandidateSource::StructuredIndex
        } else {
            CandidateSource::MetadataScan
        };
        let candidates: Box<dyn Iterator<Item = &Item> + '_> = if let Some(ids) = &ids {
            Box::new(ids.iter().filter_map(|id| index.rows.get(*id)))
        } else if let Some(ids) = &graph_ids {
            Box::new(ids.iter().filter_map(|id| index.rows.get(id)))
        } else if let Some(ref ids) = seek {
            Box::new(ids.iter().filter_map(|id| index.rows.get(id)))
        } else {
            Box::new(index.rows.values())
        };
        for (i, row) in candidates.enumerate() {
            if i >= q.max_scan {
                return Err(Error::Overloaded);
            }
            if i % 32 == 0 {
                ctl.check()?
            }
            if allowed(row) {
                eligible_count += 1;
                if let Some(slot) = row.slot {
                    vector_count += 1;
                    if slots.len() <= 4096 {
                        slots.push(slot);
                    }
                }
            }
        }
    }
    slots.sort_unstable();
    let (live, ann_available) = match &index.vectors {
        catalog::Vectors::Graph(g) => (g.len(), true),
        catalog::Vectors::DeferredGraph { .. } => (0, true),
        catalog::Vectors::Scan(v) => (v.len(), false),
    };
    let count = if unrestricted { live } else { vector_count };
    let spec = &index.stamp.definition;
    let mut details = SearchPlanDetails {
        candidates: source,
        fallback,
        ..Default::default()
    };
    let (vec_hits, approximate) = if let Some(vec) = &q.vector {
        let remaining_us = ctl
            .deadline
            .saturating_duration_since(Instant::now())
            .as_micros();
        let (mode, reason) = if ann_available {
            vector_plan(
                q,
                source,
                count,
                live,
                spec.dimensions,
                spec.hnsw.m,
                remaining_us,
            )
        } else {
            (SearchMode::Exact, PlanReason::IndexFallback)
        };
        details.reason = reason;
        details.vector_candidates = Some(count);
        let scored = if matches!(mode, SearchMode::Hnsw) {
            live.min(q.ef.saturating_mul(spec.hnsw.m).max(q.rank_window))
        } else {
            count
        };
        details.estimated_score_components = Some(scored.saturating_mul(spec.dimensions));
        if unrestricted || slots.len() > 4096 {
            index.search_broad(
                vec,
                q,
                mode,
                |i| {
                    index
                        .rows
                        .get(index.ids[i as usize].as_str())
                        .is_some_and(allowed)
                },
                ctl,
            )?
        } else {
            index.search_vector(vec, mode, &slots, q.rank_window, q.ef, ctl)?
        }
    } else {
        details.reason = if identifier {
            PlanReason::IdentifierLookup
        } else {
            PlanReason::LexicalScoring
        };
        (vec![], false)
    };
    let (text_hits, text_count) = if let Some(txt) = &q.text {
        index.text.search_bounded_count(
            txt,
            q.rank_window,
            SCRATCH,
            q.max_scan,
            |id| index.rows.get(id).is_some_and(allowed),
            || ctl.check(),
        )?
    } else {
        (vec![], 0)
    };
    if identifier {
        eligible_count = text_count;
    }
    let vb = vec_hits
        .first()
        .zip(vec_hits.last())
        .map(|(h, l)| (h.score, l.score));
    let tb = text_hits
        .first()
        .zip(text_hits.last())
        .map(|(h, l)| (h.score, l.score));
    let mut scores = BTreeMap::<&str, Scores>::new();
    for (i, h) in vec_hits.iter().enumerate() {
        scores.entry(&index.ids[h.slot as usize]).or_default().v = Some((i + 1, h.score));
    }
    for (i, h) in text_hits.iter().enumerate() {
        scores.entry(&h.id).or_default().t = Some((i + 1, h.score));
    }
    let mut ranked = Vec::with_capacity(scores.len());
    for (id, mut s) in scores {
        s.score = match (q.vector.is_some(), q.text.is_some()) {
            (true, true) => match q.fusion {
                Fusion::Rrf => {
                    s.v.map_or(0., |(r, _)| q.vector_weight / (60. + r as f64))
                        + s.t.map_or(0., |(r, _)| q.text_weight / (60. + r as f64))
                }
                Fusion::Normalized => {
                    s.v.map_or(0., |(_, v)| q.vector_weight * normalized(v, vb))
                        + s.t.map_or(0., |(_, v)| q.text_weight * normalized(v, tb))
                }
            },
            _ => s.v.or(s.t).unwrap().1,
        };
        ranked.push((id, s));
    }
    ranked.sort_unstable_by(|(a, x), (b, y)| y.score.total_cmp(&x.score).then_with(|| a.cmp(b)));
    let next = (q.offset + q.limit < ranked.len().min(q.rank_window)).then_some(q.offset + q.limit);
    let hits: Vec<_> = ranked
        .into_iter()
        .skip(q.offset)
        .take(q.limit)
        .map(|(id, s)| {
            let r = &index.rows[id];
            SearchHit {
                id: id.to_string(),
                version: r.version,
                created_at_ms: r.created,
                modified_at_ms: r.modified,
                valid_from: r.from,
                valid_until: r.until,
                evidence: r.evidence.clone(),
                embedding_id: r.vector_id.clone().filter(|_| r.vector_version.is_some()),
                vector_version: r.vector_version,
                score: s.score,
                vector_rank: s.v.map(|a| a.0),
                vector_score: s.v.map(|a| a.1),
                text_rank: s.t.map(|a| a.0),
                text_score: s.t.map(|a| a.1),
            }
        })
        .collect();
    let truncated_fusion = q.text.is_some()
        && q.vector.is_some()
        && (count > q.rank_window || text_count > q.rank_window);
    if q.require_complete && (approximate || truncated_fusion) {
        return Err(Error::Overloaded);
    }
    let plan = match (
        fallback.is_some(),
        approximate,
        q.vector.is_some(),
        q.text.is_some(),
    ) {
        (true, _, _, _) => "snapshot_fallback",
        (_, true, _, true) => "hnsw_bm25",
        (_, true, _, false) => "hnsw",
        (_, false, true, true) => "exact_bm25",
        (_, false, true, false) => "exact",
        _ => "bm25",
    };
    let graph = supporting(graph, &hits);
    let result = SearchResult::Matches {
        hits,
        watermark: index.stamp.token(),
        model: index.stamp.definition.model.clone(),
        model_version: index.stamp.definition.model_version.clone(),
        dimensions: index.stamp.definition.dimensions,
        metric: index.stamp.definition.metric,
        plan: plan.into(),
        plan_details: details,
        approximate,
        incomplete: approximate || truncated_fusion,
        eligible: eligible_count,
        next_offset: next,
        graph: graph.map(Box::new),
    };
    if crate::database::encoded_size(&result)? > q.max_result_bytes {
        return Err(Error::Overloaded);
    }
    ctl.check()?;
    Ok(result)
}

/// Exact fallback keeps only one page of source identities, a single decoded
/// vector and the requested ranking window. It also serves unbuilt indexes.
pub(super) fn stream_exact<S: CatalogRead>(
    v: &crate::graph_store::View<'_, S>,
    stamp: &journal::Stamp,
    q: &SearchQuery,
    ctl: &GraphControl,
    fallback: SearchFallback,
) -> Result<SearchResult> {
    let vector = q
        .vector
        .as_ref()
        .ok_or(Error::Invalid("exact fallback requires a vector"))?;
    catalog::check_space(&stamp.definition, vector)?;
    let (graph, graph_ids) = eligibility(v, q, ctl)?;
    let explicit = q
        .filter
        .ids
        .as_ref()
        .map(|ids| ids.iter().cloned().collect::<BTreeSet<_>>());
    let candidates = if graph_ids.is_some() {
        CandidateSource::Graph
    } else if explicit.is_some() {
        CandidateSource::ExplicitIds
    } else {
        CandidateSource::Collection
    };
    let keys = match (explicit, graph_ids) {
        (Some(a), Some(b)) => Some(a.intersection(&b).cloned().collect::<BTreeSet<_>>()),
        (a, b) => a.or(b),
    };
    let kind = match stamp.definition.source {
        SearchSource::Nodes => crate::native_adapter::models::NODE,
        SearchSource::Vectors => crate::native_adapter::models::VECTOR,
        SearchSource::Documents => "",
    };
    let mut after = String::new();
    let mut seen = 0;
    let mut matches = 0;
    let mut vector_count = 0usize;
    let mut best: Vec<SearchHit> = Vec::new();
    loop {
        ctl.check()?;
        let page = if let Some(keys) = &keys {
            keys.range((
                std::ops::Bound::Excluded(after.clone()),
                std::ops::Bound::Unbounded,
            ))
            .take(8)
            .cloned()
            .collect()
        } else {
            v.store.ids(kind, &after, 8)?
        };
        if page.is_empty() {
            break;
        }
        after = page.last().unwrap().clone();
        for id in page {
            seen += 1;
            if seen > q.max_scan || seen > stamp.definition.max_records {
                return Err(Error::Overloaded);
            }
            let Some(input) = catalog::input(v, &stamp.definition, &id, ctl)? else {
                continue;
            };
            let r = input.row;
            if !eligible(q, &r) {
                continue;
            }
            matches += 1;
            let Some(values) = input.vector else { continue };
            if matches!(vector.distance, Distance::Cosine) && values.iter().all(|&v| v == 0.) {
                continue;
            }
            vector_count += 1;
            let score = crate::memory::score(&vector.embedding, &values, stamp.definition.metric);
            let pos = best.partition_point(|h| h.score > score || h.score == score && h.id < id);
            if pos < q.rank_window {
                best.insert(
                    pos,
                    SearchHit {
                        id,
                        version: r.version,
                        created_at_ms: r.created,
                        modified_at_ms: r.modified,
                        valid_from: r.from,
                        valid_until: r.until,
                        evidence: r.evidence,
                        embedding_id: r.vector_id,
                        vector_version: r.vector_version,
                        score,
                        vector_rank: None,
                        vector_score: Some(score),
                        text_rank: None,
                        text_score: None,
                    },
                );
                best.truncate(q.rank_window);
            }
        }
    }
    let next_offset = (q.offset + q.limit < best.len()).then_some(q.offset + q.limit);
    let hits: Vec<_> = best
        .into_iter()
        .enumerate()
        .skip(q.offset)
        .take(q.limit)
        .map(|(i, mut h)| {
            h.vector_rank = Some(i + 1);
            h
        })
        .collect();
    let graph = supporting(graph, &hits);
    let result = SearchResult::Matches {
        hits,
        watermark: stamp.token(),
        model: stamp.definition.model.clone(),
        model_version: stamp.definition.model_version.clone(),
        dimensions: stamp.definition.dimensions,
        metric: stamp.definition.metric,
        plan: "stream_exact".into(),
        plan_details: SearchPlanDetails {
            reason: PlanReason::IndexFallback,
            candidates,
            fallback: Some(fallback),
            vector_candidates: Some(vector_count),
            estimated_score_components: Some(
                vector_count.saturating_mul(stamp.definition.dimensions),
            ),
            disk: None,
        },
        approximate: false,
        incomplete: false,
        eligible: matches,
        next_offset,
        graph: graph.map(Box::new),
    };
    if crate::database::encoded_size(&result)? > q.max_result_bytes {
        return Err(Error::Overloaded);
    }
    ctl.check()?;
    Ok(result)
}

fn supporting(mut graph: Option<GraphData>, hits: &[SearchHit]) -> Option<GraphData> {
    let returned: BTreeSet<_> = hits.iter().map(|h| h.id.as_str()).collect();
    match &mut graph {
        Some(GraphData::Context { products, .. }) => {
            products.retain(|p| returned.contains(p.product.node.id.as_str()))
        }
        Some(GraphData::Paths { paths }) => paths.retain(|p| {
            p.nodes
                .last()
                .is_some_and(|id| returned.contains(id.as_str()))
        }),
        _ => {}
    }
    graph
}
