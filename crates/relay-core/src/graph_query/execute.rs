use super::*;
use crate::GraphOverloadReason as Reason;
use crate::graph_store::{GraphSnapshot, HistoryKind, RecordingInterval};
use crate::native_resources::retained_json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

const PAGE: usize = 16;

fn node_bytes(n: &GraphNodeRecord) -> Result<usize> {
    Ok(96
        + size_of::<GraphNodeRecord>()
        + n.tenant_id.capacity()
        + n.partition_id.capacity()
        + n.node.id.capacity()
        + n.node.fact.evidence.capacity()
        + n.labels.iter().map(|s| 32 + s.capacity()).sum::<usize>()
        + retained_json(&n.node.properties, 0)?)
}
fn edge_bytes(e: &GraphEdgeRecord) -> Result<usize> {
    Ok(96
        + size_of::<GraphEdgeRecord>()
        + e.tenant_id.capacity()
        + e.partition_id.capacity()
        + e.edge.id.capacity()
        + e.edge.from.capacity()
        + e.edge.to.capacity()
        + e.edge.relationship.capacity()
        + e.edge.fact.evidence.capacity()
        + retained_json(&e.properties, 0)?)
}
type PathStep = (Arc<GraphEdgeRecord>, String);

#[derive(Clone)]
struct Trail {
    start: String,
    steps: Vec<PathStep>,
}
impl Trail {
    fn root(id: &str) -> Self {
        Self {
            start: id.into(),
            steps: vec![],
        }
    }
    fn vertex(&self) -> &str {
        self.steps.last().map_or(&self.start, |(_, v)| v)
    }
    fn contains_edge(&self, id: &str) -> bool {
        self.steps.iter().any(|(e, _)| e.edge.id == id)
    }
    fn extend(&self, s: &mut State<'_>, edge: Arc<GraphEdgeRecord>, to: &str) -> Result<Self> {
        s.item()?;
        s.charge(
            128 + self.start.len()
                + to.len()
                + self.steps.iter().map(|(_, v)| 80 + v.len()).sum::<usize>(),
        )?;
        let mut next = self.clone();
        next.steps.push((edge, to.into()));
        Ok(next)
    }
    fn result(&self, s: &mut State<'_>) -> Result<GraphPath> {
        s.charge(size_of::<GraphPath>() + self.start.len() + 64)?;
        let mut path = GraphPath {
            nodes: vec![self.start.clone()],
            edges: Vec::with_capacity(self.steps.len()),
        };
        for (edge, node) in &self.steps {
            s.charge(edge_bytes(edge)? + node.len() + 64)?;
            path.nodes.push(node.clone());
            path.edges.push((**edge).clone());
        }
        Ok(path)
    }
}

pub(super) struct State<'a> {
    pub(super) snapshot: &'a dyn GraphSnapshot,
    pub(super) query: &'a GraphQuery,
    control: &'a GraphControl,
    // Includes negative lookups to bound visits even with stale historical index entries.
    nodes: BTreeMap<String, Option<Arc<GraphNodeRecord>>>,
    work: GraphWork,
}
impl State<'_> {
    pub(super) fn check(&self) -> Result<()> {
        self.snapshot.read_allowance(self.remaining());
        self.control.check()
    }
    fn remaining(&self) -> usize {
        self.query
            .limits
            .max_memory_bytes
            .saturating_sub(self.work.charged_bytes)
    }
    pub(super) fn vector_coverage(&mut self) -> &mut GraphVectorCoverage {
        self.work
            .vector_coverage
            .get_or_insert_with(GraphVectorCoverage::default)
    }
    fn page_limit(&self) -> usize {
        (self.remaining() / 2048).clamp(1, PAGE)
    }
    pub(super) fn charge(&mut self, n: usize) -> Result<()> {
        self.work.charged_bytes = self.work.charged_bytes.saturating_add(n);
        if self.work.charged_bytes > self.query.limits.max_memory_bytes {
            return Err(Error::GraphOverload(Reason::QueryMemory));
        }
        Ok(())
    }
    pub(super) fn item(&mut self) -> Result<()> {
        self.check()?;
        self.work.intermediate_items += 1;
        if self.work.intermediate_items > self.query.limits.max_intermediate {
            return Err(Error::GraphOverload(Reason::IntermediateItems));
        }
        Ok(())
    }
    pub(super) fn node(&mut self, id: &str) -> Result<Option<Arc<GraphNodeRecord>>> {
        self.check()?;
        if let Some(v) = self.nodes.get(id) {
            return Ok(v.clone());
        }
        if self.nodes.len() >= self.query.limits.max_nodes {
            return Err(Error::GraphOverload(Reason::VisitedNodes));
        }
        self.charge(128 + id.len())?;
        let n = self.recorded_node(id, self.query.recorded_at)?;
        let n = n
            .filter(|n| n.node.fact.visible(self.query.valid_at))
            .map(Arc::new);
        self.nodes.insert(id.into(), n.clone());
        self.work.visited_nodes += 1;
        Ok(n)
    }
    pub(super) fn copy_node(&mut self, node: &GraphNodeRecord) -> Result<GraphNodeRecord> {
        self.charge(node_bytes(node)?)?;
        Ok(node.clone())
    }
    fn recorded_node(&mut self, id: &str, at: Option<i64>) -> Result<Option<GraphNodeRecord>> {
        self.check()?;
        let record = self.snapshot.node(id, at)?;
        if let Some(n) = &record {
            if n.node.id != id {
                return Err(Error::Layout(
                    "graph node identity differs from primary key".into(),
                ));
            }
            self.charge(node_bytes(n)?)?;
        }
        Ok(record)
    }
    fn edge(&mut self, id: &str) -> Result<Option<GraphEdgeRecord>> {
        Ok(self
            .recorded_edge(id, self.query.recorded_at)?
            .filter(|e| e.edge.fact.visible(self.query.valid_at)))
    }
    fn recorded_edge(&mut self, id: &str, at: Option<i64>) -> Result<Option<GraphEdgeRecord>> {
        self.check()?;
        self.work.examined_edges += 1;
        if self.work.examined_edges > self.query.limits.max_edges {
            return Err(Error::GraphOverload(Reason::TraversedEdges));
        }
        let e = self.snapshot.edge(id, at)?;
        if let Some(edge) = &e {
            if edge.edge.id != id {
                return Err(Error::Layout(
                    "graph edge identity differs from primary key".into(),
                ));
            }
            self.charge(edge_bytes(edge)?)?;
        }
        Ok(e)
    }
    pub(super) fn visible_edge(&mut self, id: &str) -> Result<Option<GraphEdgeRecord>> {
        let Some(edge) = self.edge(id)? else {
            return Ok(None);
        };
        if self.node(&edge.edge.from)?.is_some() && self.node(&edge.edge.to)?.is_some() {
            Ok(Some(edge))
        } else {
            Ok(None)
        }
    }
    fn binding(
        &mut self,
        namespace: &str,
        identifier: &str,
    ) -> Result<Option<crate::GraphResolution>> {
        self.check()?;
        let Some(r) = self.snapshot.resolve_details(namespace, identifier)? else {
            return Ok(None);
        };
        self.charge(
            128 + r.source_id.len()
                + r.canonical_id.len()
                + r.alias_evidence.as_ref().map_or(0, String::len)
                + r.merge_evidence.as_ref().map_or(0, String::len),
        )?;
        if self.node(&r.source_id)?.is_some() && self.node(&r.canonical_id)?.is_some() {
            Ok(Some(r))
        } else {
            Ok(None)
        }
    }
    // Callback returns true when its requested ordered prefix is complete.
    pub(super) fn incident(
        &mut self,
        vertex: &str,
        direction: Direction,
        relationship: Option<&str>,
        mut visit: impl FnMut(&mut Self, GraphEdgeRecord, Arc<GraphNodeRecord>) -> Result<bool>,
    ) -> Result<bool> {
        let mut after = None;
        // A historical wildcard can encounter the same edge under old and new types.
        let mut visited =
            (self.query.recorded_at.is_some() && relationship.is_none()).then(BTreeSet::new);
        loop {
            self.check()?;
            let page_limit = self.page_limit();
            let page = self.snapshot.adjacent(
                vertex,
                direction,
                relationship,
                self.query.recorded_at,
                after.as_deref(),
                page_limit,
            )?;
            let last = page.len() < page_limit;
            self.charge(
                page.capacity() * size_of::<(Vec<u8>, String)>()
                    + page
                        .iter()
                        .map(|(cursor, id)| cursor.capacity() + id.capacity())
                        .sum::<usize>(),
            )?;
            for (cursor, id) in page {
                self.item()?;
                after = Some(cursor);
                if let Some(ids) = &mut visited {
                    if !ids.insert(id.clone()) {
                        continue;
                    }
                    self.charge(64 + id.len())?;
                }
                let Some(e) = self.edge(&id)? else {
                    continue;
                };
                let (source, target) = match direction {
                    Direction::Outgoing => (&e.edge.from, &e.edge.to),
                    Direction::Incoming => (&e.edge.to, &e.edge.from),
                };
                if source != vertex || relationship.is_some_and(|r| r != e.edge.relationship) {
                    continue;
                }
                if let Some(n) = self.node(target)?
                    && visit(self, e, n)?
                {
                    return Ok(true);
                }
            }
            if last {
                return Ok(false);
            }
        }
    }

    pub(super) fn candidates(
        &mut self,
        source: &GraphCandidates,
        mut visit: impl FnMut(&mut Self, Arc<GraphNodeRecord>) -> Result<bool>,
    ) -> Result<()> {
        let mut after: Option<String> = None;
        match source {
            GraphCandidates::Ids { ids } => {
                let mut seen = BTreeSet::new();
                for id in ids {
                    self.item()?;
                    if seen.insert(id.as_str()) {
                        self.charge(64)?;
                        if let Some(n) = self.node(id)?
                            && visit(self, n)?
                        {
                            break;
                        }
                    }
                }
            }
            _ => loop {
                self.check()?;
                let page_limit = self.page_limit();
                let page =
                    match source {
                        GraphCandidates::Label { label } => {
                            self.snapshot
                                .nodes_by_label(label, after.as_deref(), page_limit)?
                        }
                        GraphCandidates::Property { name, value } => self
                            .snapshot
                            .nodes_by_property(name, value, after.as_deref(), page_limit)?,
                        GraphCandidates::Ids { .. } => unreachable!(),
                    };
                let last = page.len() < page_limit;
                self.charge(
                    page.capacity() * size_of::<String>()
                        + page.iter().map(String::capacity).sum::<usize>(),
                )?;
                for id in page {
                    self.item()?;
                    if let Some(n) = self.node(&id)? {
                        let indexed = match source {
                            GraphCandidates::Label { label } => n.labels.contains(label),
                            GraphCandidates::Property { name, value } => {
                                n.node.properties.get(name) == Some(value)
                            }
                            GraphCandidates::Ids { .. } => unreachable!(),
                        };
                        if !indexed {
                            return Err(Error::Layout(
                                "graph index differs from its primary record".into(),
                            ));
                        }
                        if visit(self, n)? {
                            return Ok(());
                        }
                    }
                    after = Some(id);
                }
                if last {
                    break;
                }
            },
        }
        Ok(())
    }

    fn step(
        &mut self,
        trail: &Trail,
        step: &GraphStep,
        mut next: impl FnMut(&mut Self, Trail) -> Result<bool>,
    ) -> Result<bool> {
        self.incident(
            trail.vertex(),
            step.direction,
            step.relationship.as_deref(),
            |s, e, n| {
                if !step.target.matches(&n)
                    || !step
                        .edge_properties
                        .iter()
                        .all(|(k, v)| e.properties.get(k) == Some(v))
                    || trail.contains_edge(&e.edge.id)
                {
                    return Ok(false);
                }
                let path = trail.extend(s, Arc::new(e), &n.node.id)?;
                next(s, path)
            },
        )
    }
    pub(super) fn neighbors(
        &mut self,
        start: &str,
        step: &GraphStep,
        limit: usize,
    ) -> Result<Vec<GraphPath>> {
        let mut paths = Vec::new();
        if self.node(start)?.is_some() {
            self.step(&Trail::root(start), step, |s, path| {
                paths.push(path.result(s)?);
                Ok(paths.len() >= limit)
            })?;
        }
        Ok(paths)
    }
    fn shortest_or_breadth(
        &mut self,
        start: &str,
        target: Option<&str>,
        step: &GraphStep,
        depth: usize,
        limit: usize,
    ) -> Result<Vec<GraphPath>> {
        if self.node(start)?.is_none() {
            return Ok(vec![]);
        }
        let initial = Trail::root(start);
        if target == Some(start) {
            return Ok(vec![initial.result(self)?]);
        }
        let mut paths = vec![];
        let mut seen = BTreeSet::from([start.to_owned()]);
        let mut queue = VecDeque::from([initial]);
        while let Some(path) = queue.pop_front() {
            if self.step(&path, step, |s, p| {
                if !seen.insert(p.vertex().to_owned()) {
                    return Ok(false);
                }
                s.charge(96 + p.vertex().len())?;
                if target.is_none_or(|id| id == p.vertex()) {
                    paths.push(p.result(s)?);
                    if paths.len() == limit {
                        return Ok(true);
                    }
                }
                if p.steps.len() < depth {
                    queue.push_back(p);
                }
                Ok(false)
            })? {
                break;
            }
        }
        Ok(paths)
    }
    fn dfs(
        &mut self,
        path: &Trail,
        step: &GraphStep,
        depth: usize,
        limit: usize,
        best: &mut BTreeMap<String, usize>,
        out: &mut Vec<GraphPath>,
    ) -> Result<bool> {
        self.step(path, step, |s, p| {
            let new_depth = p.steps.len();
            let previous = best.get(p.vertex()).copied();
            if previous.is_some_and(|d| d <= new_depth) {
                return Ok(false);
            }
            // A shallower route can expose descendants beyond a previously exhausted depth.
            best.insert(p.vertex().into(), new_depth);
            if previous.is_none() {
                s.charge(96 + p.vertex().len())?;
                out.push(p.result(s)?);
                if out.len() == limit {
                    return Ok(true);
                }
            }
            if new_depth < depth {
                s.dfs(&p, step, depth, limit, best, out)
            } else {
                Ok(false)
            }
        })
    }
    fn pattern(
        &mut self,
        path: &Trail,
        steps: &[GraphStep],
        limit: usize,
        out: &mut Vec<GraphPath>,
    ) -> Result<bool> {
        self.step(path, &steps[0], |s, p| {
            if steps.len() == 1 {
                out.push(p.result(s)?);
                Ok(out.len() == limit)
            } else {
                s.pattern(&p, &steps[1..], limit, out)
            }
        })
    }
    fn timeline_node(
        &mut self,
        id: &str,
        at: Option<i64>,
        visited: &mut BTreeSet<String>,
    ) -> Result<GraphNodeRecord> {
        if !visited.contains(id) {
            if self.work.visited_nodes >= self.query.limits.max_nodes {
                return Err(Error::GraphOverload(Reason::VisitedNodes));
            }
            self.charge(96 + id.len())?;
            visited.insert(id.into());
            self.work.visited_nodes += 1;
        }
        self.recorded_node(id, at)?
            .ok_or_else(|| Error::Layout("graph history points to an absent node".into()))
    }

    fn history(
        &mut self,
        kind: HistoryKind,
        id: &str,
        before: Option<i64>,
        limit: usize,
    ) -> Result<GraphData> {
        self.check()?;
        let page = self
            .snapshot
            .history(kind, id, self.query.recorded_at, before, limit)?;
        self.charge(page.intervals.capacity() * size_of::<RecordingInterval>())?;
        let mut entries = vec![];
        let mut visited = BTreeSet::new();
        for interval in page.intervals {
            self.item()?;
            let (record, validity) = match kind {
                HistoryKind::Node => {
                    let mut node = self.timeline_node(id, interval.from, &mut visited)?;
                    let validity = FactValidity::at(&node.node.fact, self.query.valid_at);
                    node.superseded_at_ms = interval.until;
                    (HistoricalRecord::Node(node), validity)
                }
                HistoryKind::Edge => {
                    let mut edge = self.recorded_edge(id, interval.from)?.ok_or_else(|| {
                        Error::Layout("graph history points to an absent edge".into())
                    })?;
                    // Historical facts may have expired in valid time. Check that each
                    // endpoint existed and was in scope at the edge's recording time.
                    self.timeline_node(&edge.edge.from, interval.from, &mut visited)?;
                    if edge.edge.from != edge.edge.to {
                        self.timeline_node(&edge.edge.to, interval.from, &mut visited)?;
                    }
                    let validity = FactValidity::at(&edge.edge.fact, self.query.valid_at);
                    edge.superseded_at_ms = interval.until;
                    (HistoricalRecord::Edge(edge), validity)
                }
            };
            self.charge(size_of::<GraphHistoryEntry>())?;
            entries.push(GraphHistoryEntry { record, validity });
        }
        Ok(GraphData::History {
            entries,
            next_before_recorded_at: page.next_before,
            history_truncated: page.truncated,
            creation_time_unknown: page.creation_unknown,
        })
    }

    fn identity_audit(&mut self, id: &str, limit: usize) -> Result<GraphData> {
        self.check()?;
        let index = self.snapshot.audit_index(id, self.query.recorded_at)?;
        self.charge(index.refs.iter().map(|r| r.id.capacity() + 64).sum())?;
        let has_more = index.refs.len() > limit;
        let mut entries = vec![];
        for reference in index.refs.iter().rev().take(limit) {
            self.item()?;
            let event = self.snapshot.audit_entry(&reference.id)?;
            if event.recorded_at_ms != reference.at || !event.involves(id) {
                return Err(Error::Layout(
                    "identity audit entry outside subject or recording index".into(),
                ));
            }
            self.charge(
                size_of::<crate::IdentityAuditEntry>() * 2
                    + event.audit_id.capacity()
                    + event.subject_id.capacity()
                    + event.binding_evidence.capacity()
                    + [&event.target_id, &event.namespace, &event.identifier]
                        .into_iter()
                        .flatten()
                        .map(String::capacity)
                        .sum::<usize>(),
            )?;
            entries.push(event);
        }
        Ok(GraphData::IdentityAudit {
            entries,
            has_more,
            history_truncated: index.first_evicted_ms.is_some(),
        })
    }

    fn operation(&mut self) -> Result<GraphData> {
        use GraphOperation::*;
        Ok(match &self.query.operation {
            GetNode { id } => GraphData::Node {
                node: self.node(id)?.map(|n| self.copy_node(&n)).transpose()?,
            },
            IdentityAudit { id, limit } => self.identity_audit(id, *limit)?,
            GetEdge { id } => GraphData::Edge {
                edge: self.visible_edge(id)?,
            },
            NodeHistory {
                id,
                before_recorded_at,
                limit,
            } => self.history(HistoryKind::Node, id, *before_recorded_at, *limit)?,
            EdgeHistory {
                id,
                before_recorded_at,
                limit,
            } => self.history(HistoryKind::Edge, id, *before_recorded_at, *limit)?,
            Resolve {
                namespace,
                identifier,
            } => {
                let node = match self.binding(namespace, identifier)? {
                    Some(binding) => self
                        .node(&binding.canonical_id)?
                        .map(|n| self.copy_node(&n))
                        .transpose()?,
                    None => None,
                };
                GraphData::Node { node }
            }
            ResolveEvidence {
                namespace,
                identifier,
            } => GraphData::Resolution {
                binding: self.binding(namespace, identifier)?,
            },
            FindNodes {
                candidates,
                filter,
                limit,
            } => {
                let mut nodes = vec![];
                self.candidates(candidates, |s, n| {
                    if filter.matches(&n) {
                        nodes.push(s.copy_node(&n)?);
                    }
                    Ok(nodes.len() == *limit)
                })?;
                GraphData::Nodes { nodes }
            }
            DetectDuplicates {
                candidates,
                property,
                spelling,
                limit,
            } => {
                let normalized = normalized_name(spelling);
                let mut nodes = vec![];
                self.candidates(candidates, |s, n| {
                    if n.node
                        .properties
                        .get(property)
                        .and_then(Value::as_str)
                        .is_some_and(|name| {
                            name.len() <= 256 && normalized_name(name) == normalized
                        })
                    {
                        nodes.push(s.copy_node(&n)?);
                    }
                    Ok(nodes.len() == *limit)
                })?;
                GraphData::Nodes { nodes }
            }
            Neighbors { start, step, limit } => GraphData::Paths {
                paths: self.neighbors(start, step, *limit)?,
            },
            Traverse {
                start,
                step,
                depth,
                limit,
                order,
            } => {
                let paths = match order {
                    TraversalOrder::BreadthFirst => {
                        self.shortest_or_breadth(start, None, step, *depth, *limit)?
                    }
                    TraversalOrder::DepthFirst => {
                        let mut out = vec![];
                        if self.node(start)?.is_some() {
                            self.dfs(
                                &Trail::root(start),
                                step,
                                *depth,
                                *limit,
                                &mut BTreeMap::from([(start.clone(), 0)]),
                                &mut out,
                            )?;
                        }
                        out
                    }
                };
                GraphData::Paths { paths }
            }
            MatchPattern {
                start,
                steps,
                limit,
            } => {
                let mut paths = vec![];
                if self.node(start)?.is_some() {
                    self.pattern(&Trail::root(start), steps, *limit, &mut paths)?;
                }
                GraphData::Paths { paths }
            }
            ShortestPath {
                start,
                target,
                step,
            } => GraphData::Paths {
                paths: self.shortest_or_breadth(
                    start,
                    Some(target),
                    step,
                    self.query.limits.max_depth,
                    1,
                )?,
            },
            CurrentPreferences { customer, policy } => GraphData::Preferences {
                relationships: self.preferences(customer, policy)?,
            },
            RankEntities {
                candidates,
                filter,
                vector,
                limit,
            } => GraphData::Ranked {
                hits: self.rank(candidates, filter, vector, *limit)?,
            },
            RankEdges { ids, vector, limit } => GraphData::RankedEdges {
                hits: self.rank_edges(ids, vector, *limit)?,
            },
            VectorExpand {
                candidates,
                vector,
                top_k,
                step,
                limit,
            } => {
                let hits = self.rank(candidates, &NodeFilter::default(), vector, *top_k)?;
                let mut remaining = *limit;
                let mut expansions = vec![];
                for origin in hits {
                    if remaining == 0 {
                        break;
                    }
                    let paths = self.neighbors(&origin.node.node.id, step, remaining)?;
                    remaining -= paths.len();
                    expansions.push(RankedExpansion { origin, paths });
                }
                GraphData::Expansions { expansions }
            }
            ProductContext {
                customer,
                candidates,
                constraints,
                policy,
                ranking,
                limit,
                ..
            } => self.products(
                customer,
                candidates,
                constraints,
                policy,
                ranking.as_ref(),
                *limit,
            )?,
        })
    }
}

fn normalized_name(name: &str) -> String {
    name.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

pub(crate) fn execute(
    snapshot: &dyn GraphSnapshot,
    query: &GraphQuery,
    control: &GraphControl,
) -> Result<GraphResult> {
    query.validate()?;
    let mut s = State {
        snapshot,
        query,
        control,
        nodes: BTreeMap::new(),
        work: GraphWork::default(),
    };
    s.check()?;
    let data = s.operation()?;
    s.check()?;
    let result = GraphResult { data, work: s.work };
    if crate::database::encoded_size(&result)? > query.limits.max_result_bytes {
        return Err(Error::GraphOverload(Reason::ResultBytes));
    }
    control.check()?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph_store::{GraphRows, ReadStore, Space, View};
    use crate::storage::Scope;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    struct ChangeDuringRead<'a> {
        flag: &'a AtomicBool,
        value: bool,
    }

    impl ReadStore for ChangeDuringRead<'_> {
        fn primary(&self, _kind: &str, _id: &str) -> Result<Option<(i64, Value)>> {
            self.flag.store(self.value, Ordering::Release);
            Ok(None)
        }
        fn key(&self, _key: &[u8]) -> Result<Option<Vec<u8>>> {
            unreachable!()
        }
        fn range(&self, _from: &[u8], _until: &[u8], _limit: usize) -> Result<GraphRows> {
            unreachable!()
        }
    }

    #[test]
    fn cancellation_and_revocation_mid_query_never_release_partial_results() {
        for revoke in [false, true] {
            let control = GraphControl {
                cancelled: Arc::new(AtomicBool::new(false)),
                authorized: Arc::new(AtomicBool::new(true)),
                deadline: Instant::now() + Duration::from_secs(1),
                expires_at: None,
            };
            let scope = Scope {
                tenant: "shop".into(),
                partition: "p1".into(),
            };
            let snapshot = View {
                space: Space {
                    scope: &scope,
                    collection: "knowledge",
                },
                store: ChangeDuringRead {
                    flag: if revoke {
                        &control.authorized
                    } else {
                        &control.cancelled
                    },
                    value: !revoke,
                },
            };
            let query = GraphQuery {
                valid_at: 1,
                recorded_at: None,
                limits: GraphLimits::default(),
                operation: GraphOperation::GetNode { id: "a".into() },
            };
            let result = execute(&snapshot, &query, &control);
            if revoke {
                assert!(!control.authorized.load(Ordering::Acquire));
                assert!(matches!(result, Err(Error::Unauthorized)));
            } else {
                assert!(control.cancelled.load(Ordering::Acquire));
                assert!(matches!(
                    result,
                    Err(Error::GraphOverload(Reason::Cancelled))
                ));
            }
        }
    }

    #[test]
    fn expired_grants_and_expired_worker_deadlines_stop_before_storage() {
        for expired_grant in [false, true] {
            let seen = AtomicBool::new(false);
            let scope = Scope {
                tenant: "t".into(),
                partition: "p".into(),
            };
            let view = View {
                space: Space {
                    scope: &scope,
                    collection: "c",
                },
                store: ChangeDuringRead {
                    flag: &seen,
                    value: true,
                },
            };
            let query = GraphQuery {
                valid_at: 1,
                recorded_at: None,
                limits: GraphLimits::default(),
                operation: GraphOperation::GetNode { id: "n".into() },
            };
            let control = GraphControl {
                cancelled: Arc::new(AtomicBool::new(false)),
                authorized: Arc::new(AtomicBool::new(true)),
                expires_at: expired_grant.then_some(0),
                deadline: if expired_grant {
                    Instant::now() + Duration::from_secs(1)
                } else {
                    Instant::now()
                },
            };
            let error = execute(&view, &query, &control).unwrap_err();
            assert!(matches!(
                (expired_grant, error),
                (true, Error::Unauthorized) | (false, Error::GraphOverload(Reason::Deadline))
            ));
            assert!(!seen.load(Ordering::Acquire));
        }
    }

    struct InconsistentIndex {
        wrong_primary: bool,
    }
    impl ReadStore for InconsistentIndex {
        fn primary(&self, _kind: &str, _id: &str) -> Result<Option<(i64, Value)>> {
            Ok(Some((
                1,
                serde_json::json!({"id":if self.wrong_primary{"different"}else{"n"},"labels":["AnotherLabel"],"properties":{},"fact":{"valid_from":0,"valid_until":null,"evidence":"test","inferred":false}}),
            )))
        }
        fn key(&self, _key: &[u8]) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn range(&self, from: &[u8], _until: &[u8], _limit: usize) -> Result<GraphRows> {
            Ok(vec![([from, b"n"].concat(), b"n".to_vec())])
        }
    }

    #[test]
    fn inconsistent_primary_or_materialized_index_returns_no_rows() {
        for wrong_primary in [false, true] {
            let scope = Scope {
                tenant: "t".into(),
                partition: "p".into(),
            };
            let view = View {
                space: Space {
                    scope: &scope,
                    collection: "c",
                },
                store: InconsistentIndex { wrong_primary },
            };
            let query = GraphQuery {
                valid_at: 1,
                recorded_at: None,
                limits: GraphLimits::default(),
                operation: GraphOperation::FindNodes {
                    candidates: GraphCandidates::Label {
                        label: "Wanted".into(),
                    },
                    filter: NodeFilter::default(),
                    limit: 1,
                },
            };
            let control = GraphControl {
                cancelled: Arc::new(AtomicBool::new(false)),
                authorized: Arc::new(AtomicBool::new(true)),
                expires_at: None,
                deadline: Instant::now() + Duration::from_secs(1),
            };
            assert!(matches!(
                execute(&view, &query, &control),
                Err(Error::Layout(_))
            ));
        }
    }
}
