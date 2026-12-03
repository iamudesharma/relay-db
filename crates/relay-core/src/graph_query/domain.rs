use super::execute::State;
use super::*;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

const PREFERENCES: [&str; 7] = [
    "LIKES",
    "DISLIKES",
    "PREFERS",
    "AVOIDS",
    "OWNS",
    "PURCHASED",
    "INTERESTED_IN",
];
const PRODUCT_LINKS: [&str; 4] = ["HAS_FEATURE", "MADE_BY", "BELONGS_TO", "COMPATIBLE_WITH"];

fn negative(kind: &str) -> bool {
    matches!(kind, "DISLIKES" | "AVOIDS")
}

fn compare_statements(a: &GraphEdgeRecord, b: &GraphEdgeRecord, order: ConflictOrder) -> Ordering {
    let explicit = (!a.edge.fact.inferred).cmp(&!b.edge.fact.inferred);
    // Legacy evidence can lack a server recording timestamp. Compare its valid time only
    // after the presence and order of known recording timestamps have been compared.
    let latest = a
        .modified_at_ms
        .cmp(&b.modified_at_ms)
        .then(a.edge.fact.valid_from.cmp(&b.edge.fact.valid_from));
    let priority = match order {
        ConflictOrder::ExplicitFirst => explicit.then(latest),
        ConflictOrder::LatestFirst => latest.then(explicit),
    };
    priority
        .then(negative(&a.edge.relationship).cmp(&negative(&b.edge.relationship)))
        .then(a.edge.id.cmp(&b.edge.id))
}

/// Identity mappings are current knowledge and apply only to the current recording frontier.
#[derive(Default)]
struct Identities {
    canonical: BTreeMap<String, String>,
    evidence: BTreeMap<String, crate::GraphResolution>,
}
impl Identities {
    fn id(&mut self, s: &mut State<'_>, id: &str) -> Result<String> {
        s.item()?;
        s.charge(id.len() + size_of::<String>())?;
        if s.query.recorded_at.is_some() {
            return Ok(id.to_owned());
        }
        if let Some(target) = self.canonical.get(id) {
            return Ok(target.clone());
        }
        let mut target = id.to_owned();
        if let Some(binding) = s.snapshot.merge_binding(id)?
            && s.node(&binding.source_id)?.is_some()
            && s.node(&binding.canonical_id)?.is_some()
        {
            s.charge(
                192 + id.len()
                    + binding.canonical_id.len() * 2
                    + binding.merge_evidence.as_ref().map_or(0, String::len),
            )?;
            target.clone_from(&binding.canonical_id);
            self.evidence.insert(id.to_owned(), binding);
        }
        s.charge(128 + id.len() + target.len())?;
        self.canonical.insert(id.to_owned(), target.clone());
        Ok(target)
    }
    fn members(&mut self, s: &mut State<'_>, canonical: &str) -> Result<Vec<String>> {
        s.check()?;
        let mut ids = vec![canonical.to_owned()];
        if s.query.recorded_at.is_some() {
            return Ok(ids);
        }
        for source in s
            .snapshot
            .merged_sources(canonical, s.query.limits.max_nodes)?
        {
            s.charge(64 + source.len())?;
            if s.node(&source)?.is_none() {
                continue;
            }
            if self.id(s, &source)? != canonical {
                return Err(Error::Layout(
                    "inconsistent canonical entity membership".into(),
                ));
            }
            ids.push(source);
        }
        Ok(ids)
    }
}
impl State<'_> {
    pub(super) fn preferences(
        &mut self,
        customer: &str,
        policy: &PreferencePolicy,
    ) -> Result<Vec<GraphEdgeRecord>> {
        self.collect_preferences(customer, policy, &mut Identities::default())
    }

    fn collect_preferences(
        &mut self,
        customer: &str,
        policy: &PreferencePolicy,
        identities: &mut Identities,
    ) -> Result<Vec<GraphEdgeRecord>> {
        if self.node(customer)?.is_none() {
            return Ok(vec![]);
        }
        let owner = identities.id(self, customer)?;
        let mut current = BTreeMap::<(String, &str), GraphEdgeRecord>::new();
        for member in identities.members(self, &owner)? {
            for kind in PREFERENCES {
                self.incident(&member, Direction::Outgoing, Some(kind), |s, e, _target| {
                    if e.edge.fact.inferred && !policy.include_inferred {
                        return Ok(false);
                    }
                    let family = match kind {
                        "OWNS" => "ownership",
                        "PURCHASED" => "purchase",
                        _ => "preference",
                    };
                    let key = (identities.id(s, &e.edge.to)?, family);
                    if current
                        .get(&key)
                        .is_none_or(|old| compare_statements(&e, old, policy.order).is_gt())
                    {
                        s.charge(128 + key.0.len())?;
                        current.insert(key, e);
                    }
                    Ok(false)
                })?;
            }
        }
        Ok(current.into_values().collect())
    }

    fn semantic(
        &mut self,
        properties: &Value,
        vector: &GraphVectorQuery,
    ) -> Result<Option<VectorEvidence>> {
        self.vector_coverage().candidates += 1;
        let Some(id) = properties.get("embedding_id").and_then(Value::as_str) else {
            self.vector_coverage().missing_reference += 1;
            return Ok(None);
        };
        self.check()?;
        let Some(stored) = self.snapshot.embedding(id)? else {
            self.vector_coverage().missing_embedding += 1;
            return Ok(None);
        };
        self.charge(
            256 + stored.values.capacity() * size_of::<f32>()
                + stored
                    .metadata
                    .iter()
                    .map(|(k, v)| 96 + k.capacity() + v.capacity())
                    .sum::<usize>(),
        )?;
        if stored.metadata.get("model") != Some(&vector.model)
            || stored.metadata.get("model_version") != Some(&vector.model_version)
        {
            self.vector_coverage().different_model += 1;
            return Ok(None);
        }
        // Matching model/version rows with different dimensions are corrupt or misconfigured.
        // Silently skipping such rows would give a misleading exact top-K.
        if stored.values.len() != vector.embedding.len() {
            return Err(Error::Invalid(
                "graph embedding dimension differs from matching model/version",
            ));
        }
        if matches!(vector.distance, Distance::Cosine) && stored.values.iter().all(|&x| x == 0.) {
            self.vector_coverage().zero_cosine_norm += 1;
            return Ok(None);
        }
        let score = crate::memory::score(&stored.values, &vector.embedding, vector.distance);
        self.vector_coverage().scored += 1;
        Ok(Some(VectorEvidence {
            vector_id: id.into(),
            model: vector.model.clone(),
            model_version: vector.model_version.clone(),
            score,
        }))
    }

    pub(super) fn rank(
        &mut self,
        candidates: &GraphCandidates,
        filter: &NodeFilter,
        vector: &GraphVectorQuery,
        limit: usize,
    ) -> Result<Vec<RankedEntity>> {
        let mut hits = Vec::<RankedEntity>::new();
        self.candidates(candidates, |s, node| {
            if !filter.matches(&node) {
                return Ok(false);
            }
            if let Some(v) = s.semantic(&node.node.properties, vector)? {
                let at = hits.partition_point(|existing| {
                    existing.score.total_cmp(&v.score).is_gt()
                        || existing.score == v.score && existing.node.node.id < node.node.id
                });
                if at < limit {
                    if hits.len() == limit {
                        hits.pop();
                    }
                    hits.insert(
                        at,
                        RankedEntity {
                            node: s.copy_node(&node)?,
                            vector_id: v.vector_id,
                            score: v.score,
                        },
                    );
                }
            }
            Ok(false)
        })?;
        Ok(hits)
    }

    pub(super) fn rank_edges(
        &mut self,
        ids: &[String],
        vector: &GraphVectorQuery,
        limit: usize,
    ) -> Result<Vec<RankedEdge>> {
        let mut hits = Vec::<RankedEdge>::new();
        let mut seen = BTreeSet::new();
        for id in ids {
            self.item()?;
            if !seen.insert(id) {
                continue;
            }
            self.charge(64)?;
            let Some(edge) = self.visible_edge(id)? else {
                continue;
            };
            let Some(score) = self.semantic(&edge.properties, vector)? else {
                continue;
            };
            let at = hits.partition_point(|current| {
                current
                    .vector
                    .score
                    .total_cmp(&score.score)
                    .reverse()
                    .then_with(|| current.edge.edge.id.cmp(id))
                    .is_lt()
            });
            if at < limit {
                if hits.len() == limit {
                    hits.pop();
                }
                hits.insert(
                    at,
                    RankedEdge {
                        edge,
                        vector: score,
                    },
                );
            }
        }
        Ok(hits)
    }

    pub(super) fn products(
        &mut self,
        customer: &str,
        candidates: &GraphCandidates,
        c: &ProductConstraints,
        policy: &PreferencePolicy,
        ranking: Option<&GraphVectorQuery>,
        limit: usize,
    ) -> Result<GraphData> {
        self.charge(
            size_of::<ProductConstraints>()
                + c.currency.as_ref().map_or(0, String::capacity)
                + c.category.as_ref().map_or(0, String::capacity)
                + c.required_features
                    .iter()
                    .chain(&c.excluded_features)
                    .chain(&c.compatible_with)
                    .map(|id| size_of::<String>() + id.capacity())
                    .sum::<usize>(),
        )?;
        if self.node(customer)?.is_none() {
            return Ok(GraphData::Context {
                preferences: vec![],
                products: vec![],
                constraints: c.clone(),
                identity_evidence: vec![],
            });
        }
        let mut identities = Identities::default();
        let preferences = self.collect_preferences(customer, policy, &mut identities)?;
        let mut canonical_set = |values: &[String]| {
            values
                .iter()
                .map(|v| identities.id(self, v))
                .collect::<Result<BTreeSet<_>>>()
        };
        let required = canonical_set(&c.required_features)?;
        let excluded_features = canonical_set(&c.excluded_features)?;
        let compatible = canonical_set(&c.compatible_with)?;
        let category = c
            .category
            .as_ref()
            .map(|v| identities.id(self, v))
            .transpose()?;
        let mut seen = BTreeSet::new();
        let mut excluded = BTreeSet::new();
        let mut positive = BTreeMap::new();
        for e in &preferences {
            if negative(&e.edge.relationship) {
                excluded.insert(identities.id(self, &e.edge.to)?);
            }
            if matches!(&*e.edge.relationship, "LIKES" | "PREFERS" | "INTERESTED_IN") {
                positive.insert(identities.id(self, &e.edge.to)?, e.edge.id.as_str());
            }
        }
        let mut products = Vec::new();
        self.candidates(candidates, |s, node| {
            let canonical = identities.id(s, &node.node.id)?;
            if !seen.insert(canonical.clone()) {
                return Ok(false);
            }
            s.charge(64 + canonical.len())?;
            let Some(node) = s.node(&canonical)? else {
                return Ok(false);
            };
            let id = canonical.as_str();
            if excluded.contains(id)
                || !node.labels.iter().any(|x| x == "Product")
                || node.node.fact.inferred && !policy.include_inferred
            {
                return Ok(false);
            }
            let p = &node.node.properties;
            if c.require_available && p.get("available").and_then(Value::as_bool) != Some(true)
                || c.currency.as_deref().is_some_and(|currency| {
                    p.get("currency").and_then(Value::as_str) != Some(currency)
                })
                || c.max_price_minor.is_some_and(|cap| {
                    p.get("price_minor")
                        .and_then(Value::as_i64)
                        .is_none_or(|cost| cost < 0 || cost > cap)
                })
            {
                return Ok(false);
            }
            let mut evidence = vec![];
            let mut matches = BTreeSet::new();
            if let Some(pref) = positive.get(id) {
                matches.insert((*pref).to_owned());
            }
            let mut links = BTreeSet::new();
            for member in identities.members(s, id)? {
                for kind in PRODUCT_LINKS {
                    // Inspect the entire adjacency for hard exclusions. Returning a partial
                    // recommendation on budget exhaustion could admit an excluded product.
                    let veto = s.incident(
                        &member,
                        Direction::Outgoing,
                        Some(kind),
                        |s, edge, target_node| {
                            let canonical_target = identities.id(s, &edge.edge.to)?;
                            let target = canonical_target.as_str();
                            if excluded.contains(target)
                                || kind == "HAS_FEATURE" && excluded_features.contains(target)
                            {
                                return Ok(true);
                            }
                            if !policy.include_inferred
                                && (edge.edge.fact.inferred || target_node.node.fact.inferred)
                            {
                                return Ok(false);
                            }
                            if let Some(pref) = positive.get(target) {
                                matches.insert((*pref).to_owned());
                            }
                            links.insert((kind, canonical_target));
                            evidence.push(edge);
                            Ok(false)
                        },
                    )?;
                    if veto {
                        return Ok(false);
                    }
                }
            }
            if !required
                .iter()
                .all(|f| links.contains(&("HAS_FEATURE", f.clone())))
                || !compatible
                    .iter()
                    .all(|p| links.contains(&("COMPATIBLE_WITH", p.clone())))
                || category
                    .as_ref()
                    .is_some_and(|cat| !links.contains(&("BELONGS_TO", cat.clone())))
            {
                return Ok(false);
            }
            let vector = ranking
                .map(|v| s.semantic(&node.node.properties, v))
                .transpose()?
                .flatten();
            let candidate = ProductMatch {
                product: s.copy_node(&node)?,
                matched_preference_ids: matches.into_iter().collect(),
                relationships: evidence,
                vector,
            };
            let at = products.partition_point(|prev| product_order(prev, &candidate).is_le());
            if at < limit {
                if products.len() == limit {
                    products.pop();
                }
                products.insert(at, candidate);
            }
            Ok(false)
        })?;
        Ok(GraphData::Context {
            preferences,
            products,
            constraints: c.clone(),
            identity_evidence: identities.evidence.into_values().collect(),
        })
    }
}

fn product_order(a: &ProductMatch, b: &ProductMatch) -> Ordering {
    b.matched_preference_ids
        .len()
        .cmp(&a.matched_preference_ids.len())
        .then_with(|| match (&a.vector, &b.vector) {
            (Some(x), Some(y)) => y.score.total_cmp(&x.score),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        })
        .then(a.product.node.id.cmp(&b.product.node.id))
}
