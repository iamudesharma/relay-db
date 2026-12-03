//! Bounded derived HNSW graph for one authorized embedding space. Slot numbers
//! are local to a single generation. The caller owns the scope and watermark.
use crate::{Distance, Error, Result};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

pub(crate) use crate::vector_quantized as quantized;
mod snapshot;
#[cfg(test)]
mod tests;

const EMPTY: u32 = u32::MAX;
const MAX_LEVEL: usize = 8;
const MAX_CAPACITY: usize = 1_000_000;
const MAX_EF: usize = 4096;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HnswConfig {
    pub m: usize,
    pub ef_construction: usize,
}

impl Default for HnswConfig {
    fn default() -> Self {
        Self {
            m: 12,
            ef_construction: 64,
        }
    }
}

impl HnswConfig {
    fn check(self) -> Result<()> {
        if !(4..=64).contains(&self.m) || !(self.m..=512).contains(&self.ef_construction) {
            return Err(Error::Invalid(
                "invalid HNSW connectivity or construction effort",
            ));
        }
        Ok(())
    }
    fn level_shift(self) -> usize {
        self.m.ilog2() as usize
    }
    fn level(self, slot: u32) -> usize {
        // A permutation of the low bits gives geometric layers with known
        // maximum membership for every prefix of the allocated slots.
        let mixed = slot.wrapping_mul(0x9e37_79b9).wrapping_add(0x85eb_ca6b);
        (mixed.trailing_zeros() as usize / self.level_shift()).min(MAX_LEVEL)
    }
    fn edge_capacity(self, count: usize) -> usize {
        let mut n = count;
        let mut total = 2 * count * self.m;
        for _ in 0..MAX_LEVEL {
            n = n.div_ceil(1 << self.level_shift());
            total += n * self.m;
        }
        total
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct VectorHit {
    pub slot: u32,
    pub score: f64,
}

fn best_first(a: &VectorHit, b: &VectorHit) -> Ordering {
    b.score
        .total_cmp(&a.score)
        .then_with(|| a.slot.cmp(&b.slot))
}

struct LayerSearch {
    entry: u32,
    level: usize,
    ef: usize,
}

#[derive(Clone, Copy)]
struct Candidate {
    hit: VectorHit,
    expanded: bool,
}

#[derive(Clone, Copy)]
struct Node {
    edge_offset: usize,
    norm_squared: f64,
    level: u8,
    deleted: bool,
}

pub struct HnswIndex {
    dim: usize,
    metric: Distance,
    config: HnswConfig,
    capacity: usize,
    nodes: Vec<Node>,
    vectors: Vec<f32>,
    links: Vec<u32>,
    entry: Option<u32>,
    live: usize,
}

/// Scores current slots inside one immutable index generation.
pub struct ExactScorer<'a> {
    index: &'a HnswIndex,
    query: &'a [f32],
    norm: f64,
}
impl ExactScorer<'_> {
    pub fn score(&self, slot: u32) -> Result<f64> {
        if self
            .index
            .nodes
            .get(slot as usize)
            .is_none_or(|node| node.deleted)
        {
            return Err(Error::NotFound);
        }
        Ok(self.index.exact_score_prepared(self.query, self.norm, slot))
    }
}

fn allocate<T>(capacity: usize) -> Result<Vec<T>> {
    let mut vec = Vec::new();
    vec.try_reserve_exact(capacity)
        .map_err(|_| Error::Overloaded)?;
    Ok(vec)
}

fn norm_squared(values: &[f32]) -> f64 {
    values.iter().map(|&x| f64::from(x).powi(2)).sum()
}

pub(crate) fn supported_dimension(dim: usize) -> bool {
    matches!(dim, 100 | 384 | 768 | 1536 | 3072)
}

pub(crate) fn supported_bytes(bytes: usize) -> bool {
    bytes.is_multiple_of(4) && supported_dimension(bytes / 4)
}

pub fn validate_values(values: &[f32], dim: usize, metric: Distance) -> Result<()> {
    if values.len() != dim || !supported_dimension(dim) || values.iter().any(|v| !v.is_finite()) {
        return Err(Error::Invalid(
            "invalid vector dimension or nonfinite component",
        ));
    }
    if matches!(metric, Distance::Cosine) && values.iter().all(|&n| n == 0.0) {
        return Err(Error::Invalid("cosine requires nonzero vectors"));
    }
    Ok(())
}

/// Bounded top-K for an ordered stream. Ties use ascending slot, so an exact
/// adapter can assign slots in stable record-ID order.
pub struct ExactTopK {
    hits: Vec<VectorHit>,
    k: usize,
}
impl ExactTopK {
    pub fn new(k: usize) -> Result<Self> {
        if !(1..=MAX_EF).contains(&k) {
            return Err(Error::Invalid("invalid vector top K"));
        }
        Ok(Self {
            hits: allocate(k + 1)?,
            k,
        })
    }
    pub fn offer(&mut self, hit: VectorHit) {
        if self.hits.len() == self.k && !best_first(&hit, self.hits.last().unwrap()).is_lt() {
            return;
        }
        let index = self.hits.partition_point(|a| best_first(a, &hit).is_lt());
        self.hits.insert(index, hit);
        self.hits.truncate(self.k);
    }
    pub fn into_hits(self) -> Vec<VectorHit> {
        self.hits
    }
}

impl HnswIndex {
    /// Admission includes the contiguous retained arrays and the scratch for one
    /// insert. Concurrent queries reserve their own separate query_bytes().
    pub fn estimated_bytes(dim: usize, config: HnswConfig, capacity: usize) -> Result<usize> {
        config.check()?;
        if !supported_dimension(dim) || capacity > MAX_CAPACITY {
            return Err(Error::Invalid(
                "unsupported vector dimensions or index capacity",
            ));
        }
        let scratch = Self::query_bytes(capacity, config.ef_construction)?
            + (MAX_LEVEL + 1)
                * (size_of::<(usize, Vec<u32>)>() + config.m * (4 + size_of::<usize>()))
            + (config.ef_construction + 2) * size_of::<VectorHit>()
            + 4096;
        capacity
            .checked_mul(size_of::<Node>() + dim * 4)
            .and_then(|total| {
                total.checked_add(config.edge_capacity(capacity) * 4 + scratch + size_of::<Self>())
            })
            .ok_or(Error::Overloaded)
    }
    pub fn query_bytes(capacity: usize, ef: usize) -> Result<usize> {
        if capacity > MAX_CAPACITY || !(1..=MAX_EF).contains(&ef) {
            return Err(Error::Invalid("invalid HNSW query bounds"));
        }
        Ok(capacity.div_ceil(64) * 8
            + (ef + 1) * (size_of::<Candidate>() + size_of::<VectorHit>() * 2)
            + 512)
    }
    pub fn new(
        dim: usize,
        metric: Distance,
        config: HnswConfig,
        capacity: usize,
        budget_bytes: usize,
    ) -> Result<Self> {
        if Self::estimated_bytes(dim, config, capacity)? > budget_bytes {
            return Err(Error::Overloaded);
        }
        Ok(Self {
            dim,
            metric,
            config,
            capacity,
            nodes: allocate(capacity)?,
            vectors: allocate(dim * capacity)?,
            links: allocate(config.edge_capacity(capacity))?,
            entry: None,
            live: 0,
        })
    }
    pub fn len(&self) -> usize {
        self.live
    }
    pub fn is_empty(&self) -> bool {
        self.live == 0
    }
    pub fn slots(&self) -> usize {
        self.nodes.len()
    }
    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.nodes.capacity() * size_of::<Node>()
            + self.vectors.capacity() * 4
            + self.links.capacity() * 4
    }
    fn row(&self, slot: u32) -> &[f32] {
        let off = slot as usize * self.dim;
        &self.vectors[off..off + self.dim]
    }
    fn bounds(&self, slot: u32, level: usize) -> std::ops::Range<usize> {
        let start = self.nodes[slot as usize].edge_offset;
        if level == 0 {
            start..start + 2 * self.config.m
        } else {
            start + (level + 1) * self.config.m..start + (level + 2) * self.config.m
        }
    }
    fn neighbors(&self, slot: u32, level: usize) -> impl Iterator<Item = u32> + '_ {
        let links = self.links[self.bounds(slot, level)]
            .iter()
            .copied()
            .take_while(|&p| p != EMPTY);
        // Two level-zero insertion-order neighbors keep all slots reachable
        // under ties and aggressive pruning. They need no retained link bytes.
        let prev = (level == 0 && slot > 0).then(|| slot - 1);
        let next = (level == 0 && (slot as usize) + 1 < self.slots()).then_some(slot + 1);
        links.chain(prev).chain(next)
    }
    fn navigation_score(&self, values: &[f32], norm: f64, slot: u32) -> f64 {
        let other = self.row(slot);
        match self.metric {
            Distance::Euclidean => -values
                .iter()
                .zip(other)
                .map(|(&a, &b)| (f64::from(a) - f64::from(b)).powi(2))
                .sum::<f64>(),
            Distance::Dot | Distance::Cosine => {
                let dot = values
                    .iter()
                    .zip(other)
                    .map(|(&a, &b)| f64::from(a) * f64::from(b))
                    .sum::<f64>();
                if matches!(self.metric, Distance::Dot) {
                    dot
                } else {
                    dot / (norm * self.nodes[slot as usize].norm_squared).sqrt()
                }
            }
        }
    }
    pub fn exact_scorer<'a>(&'a self, query: &'a [f32]) -> Result<ExactScorer<'a>> {
        validate_values(query, self.dim, self.metric)?;
        Ok(ExactScorer {
            index: self,
            query,
            norm: norm_squared(query),
        })
    }
    pub fn exact_score(&self, slot: u32, query: &[f32]) -> Result<f64> {
        self.exact_scorer(query)?.score(slot)
    }
    pub fn verify(&self, check: &mut impl FnMut() -> Result<()>) -> Result<()> {
        let fail = || Error::Invalid("invalid HNSW topology");
        if self.vectors.len() != self.slots() * self.dim
            || self.live != self.nodes.iter().filter(|node| !node.deleted).count()
        {
            return Err(fail());
        }
        let mut off = 0;
        let mut highest = None;
        for (slot, node) in self.nodes.iter().enumerate() {
            check()?;
            let level = self.config.level(slot as u32);
            if node.edge_offset != off || usize::from(node.level) != level {
                return Err(fail());
            }
            let row = self.row(slot as u32);
            validate_values(row, self.dim, self.metric)?;
            if norm_squared(row) != node.norm_squared {
                return Err(fail());
            }
            for l in 0..=level {
                let width = if l == 0 {
                    2 * self.config.m
                } else {
                    self.config.m
                };
                let list = self.links.get(off..off + width).ok_or_else(fail)?;
                let mut tail = false;
                for (pos, &v) in list.iter().enumerate() {
                    if v == EMPTY {
                        tail = true;
                    } else if tail
                        || v as usize == slot
                        || v as usize >= self.slots()
                        || self.config.level(v) < l
                        || list[..pos].contains(&v)
                    {
                        return Err(fail());
                    }
                }
                off += width;
            }
            if highest.is_none_or(|(_, prior)| level > prior) {
                highest = Some((slot as u32, level));
            }
        }
        if off != self.links.len() || self.entry != highest.map(|(s, _)| s) {
            return Err(fail());
        }
        check()
    }
    fn exact_score_prepared(&self, query: &[f32], query_norm: f64, slot: u32) -> f64 {
        if matches!(self.metric, Distance::Cosine) {
            let dot = query
                .iter()
                .zip(self.row(slot))
                .map(|(&a, &b)| f64::from(a) * f64::from(b))
                .sum::<f64>();
            dot / (query_norm * self.nodes[slot as usize].norm_squared).sqrt()
        } else {
            crate::memory::score(query, self.row(slot), self.metric)
        }
    }
    fn greedy(
        &self,
        values: &[f32],
        norm: f64,
        mut at: u32,
        level: usize,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<u32> {
        let mut score = self.navigation_score(values, norm, at);
        loop {
            check()?;
            let previous = at;
            for slot in self.neighbors(previous, level) {
                let new = self.navigation_score(values, norm, slot);
                if new > score {
                    at = slot;
                    score = new;
                }
            }
            if at == previous {
                return Ok(at);
            }
        }
    }
    fn beam(
        &self,
        query: &[f32],
        norm: f64,
        search: LayerSearch,
        check: &mut impl FnMut() -> Result<()>,
        mut observe: impl FnMut(VectorHit),
    ) -> Result<Vec<Candidate>> {
        let LayerSearch { entry, level, ef } = search;
        let mut seen = allocate(self.slots().div_ceil(64))?;
        seen.resize(self.slots().div_ceil(64), 0_u64);
        let mut frontier = allocate(ef + 1)?;
        let first = VectorHit {
            slot: entry,
            score: self.navigation_score(query, norm, entry),
        };
        frontier.push(Candidate {
            hit: first,
            expanded: false,
        });
        seen[(entry / 64) as usize] |= 1u64 << (entry % 64);
        observe(first);
        while let Some(i) = frontier.iter().position(|x| !x.expanded) {
            check()?;
            let center = frontier[i].hit.slot;
            frontier[i].expanded = true;
            for slot in self.neighbors(center, level) {
                let mark = &mut seen[(slot / 64) as usize];
                let bit = 1u64 << (slot % 64);
                if *mark & bit != 0 {
                    continue;
                }
                *mark |= bit;
                let hit = VectorHit {
                    slot,
                    score: self.navigation_score(query, norm, slot),
                };
                observe(hit);
                if frontier.len() == ef && !best_first(&hit, &frontier.last().unwrap().hit).is_lt()
                {
                    continue;
                }
                let pos = frontier.partition_point(|x| best_first(&x.hit, &hit).is_lt());
                frontier.insert(
                    pos,
                    Candidate {
                        hit,
                        expanded: false,
                    },
                );
                frontier.truncate(ef);
            }
        }
        Ok(frontier)
    }
    fn choose_links(
        &self,
        candidates: &[Candidate],
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Vec<u32>> {
        let mut selected = allocate(self.config.m)?;
        for candidate in candidates {
            check()?;
            let slot = candidate.hit.slot;
            // The paper's diversity heuristic avoids spending every link on
            // near duplicates. Its dissimilarity ordering also applies to L2.
            if selected.iter().all(|&other| {
                self.navigation_score(
                    self.row(slot),
                    self.nodes[slot as usize].norm_squared,
                    other,
                ) < candidate.hit.score
            }) {
                selected.push(slot);
                if selected.len() == self.config.m {
                    break;
                }
            }
        }
        for entry in candidates {
            if selected.len() == self.config.m {
                break;
            }
            if !selected.contains(&entry.hit.slot) {
                selected.push(entry.hit.slot);
            }
        }
        Ok(selected)
    }
    pub fn insert(
        &mut self,
        values: &[f32],
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<u32> {
        validate_values(values, self.dim, self.metric)?;
        if self.slots() == self.capacity {
            return Err(Error::Overloaded);
        }
        check()?;
        let slot = self.slots() as u32;
        let level = self.config.level(slot);
        let norm = norm_squared(values);
        let mut new_links = allocate(level + 1)?;
        if let Some(mut at) = self.entry {
            let top = self.nodes[at as usize].level as usize;
            for l in ((level + 1)..=top).rev() {
                at = self.greedy(values, norm, at, l, check)?;
            }
            for l in (0..=level.min(top)).rev() {
                let candidates = self.beam(
                    values,
                    norm,
                    LayerSearch {
                        entry: at,
                        level: l,
                        ef: self.config.ef_construction,
                    },
                    check,
                    |_| {},
                )?;
                at = candidates[0].hit.slot;
                new_links.push((l, self.choose_links(&candidates, check)?));
            }
        }
        // All cancellation points and allocations precede publication.
        // Reverse changes are preplanned so a cancelled insert is atomic.
        let mut reverse = allocate((level + 1) * self.config.m)?;
        for (l, selected) in &new_links {
            for &other in selected {
                check()?;
                let bounds = self.bounds(other, *l);
                if let Some(i) = self.links[bounds.clone()].iter().position(|&n| n == EMPTY) {
                    reverse.push(bounds.start + i);
                    continue;
                }
                let row = self.row(other);
                let n = self.nodes[other as usize].norm_squared;
                let mut worst = None;
                let mut lowest = self.navigation_score(values, norm, other);
                for i in bounds {
                    let s = self.navigation_score(row, n, self.links[i]);
                    if s < lowest {
                        lowest = s;
                        worst = Some(i);
                    }
                }
                if let Some(i) = worst {
                    reverse.push(i);
                }
            }
        }
        check()?;
        let off = self.links.len();
        self.links.resize(off + (2 + level) * self.config.m, EMPTY);
        self.nodes.push(Node {
            edge_offset: off,
            level: level as u8,
            norm_squared: norm,
            deleted: false,
        });
        self.vectors.extend_from_slice(values);
        for (l, selected) in new_links {
            let offset = self.bounds(slot, l).start;
            self.links[offset..offset + selected.len()].copy_from_slice(&selected);
        }
        for pos in reverse {
            self.links[pos] = slot;
        }
        if self
            .entry
            .is_none_or(|e| self.nodes[e as usize].level < level as u8)
        {
            self.entry = Some(slot);
        }
        self.live += 1;
        Ok(slot)
    }
    pub fn delete(&mut self, slot: u32) -> Result<()> {
        let node = self.nodes.get_mut(slot as usize).ok_or(Error::NotFound)?;
        if node.deleted {
            return Err(Error::NotFound);
        }
        node.deleted = true;
        self.live -= 1;
        Ok(())
    }
    pub fn replace(
        &mut self,
        old: u32,
        values: &[f32],
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<u32> {
        if self.nodes.get(old as usize).is_none_or(|n| n.deleted) {
            return Err(Error::NotFound);
        }
        let new = self.insert(values, check)?;
        self.delete(old)?;
        Ok(new)
    }
    pub fn search(
        &self,
        query: &[f32],
        k: usize,
        ef: usize,
        eligible: impl Fn(u32) -> bool,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Vec<VectorHit>> {
        validate_values(query, self.dim, self.metric)?;
        if ef < k || ef > MAX_EF {
            return Err(Error::Invalid(
                "HNSW search effort must cover requested top K",
            ));
        }
        let mut best = ExactTopK::new(k)?;
        check()?;
        let Some(mut at) = self.entry else {
            return Ok(Vec::new());
        };
        let norm = norm_squared(query);
        for l in (1..=self.nodes[at as usize].level as usize).rev() {
            at = self.greedy(query, norm, at, l, check)?;
        }
        self.beam(
            query,
            norm,
            LayerSearch {
                entry: at,
                level: 0,
                ef,
            },
            check,
            |hit| {
                if !self.nodes[hit.slot as usize].deleted && eligible(hit.slot) {
                    best.offer(hit);
                }
            },
        )?;
        let mut hits = best.into_hits();
        for hit in &mut hits {
            hit.score = self.exact_score_prepared(query, norm, hit.slot);
        }
        hits.sort_unstable_by(best_first);
        check()?;
        Ok(hits)
    }
    /// Score an indexed hard-filter posting list without inspecting other rows.
    pub fn exact_slots(
        &self,
        query: &[f32],
        k: usize,
        slots: &[u32],
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Vec<VectorHit>> {
        validate_values(query, self.dim, self.metric)?;
        let mut best = ExactTopK::new(k)?;
        let mut previous = None;
        let norm = norm_squared(query);
        check()?;
        for (i, &slot) in slots.iter().enumerate() {
            if i % 16 == 0 {
                check()?;
            }
            if previous.is_some_and(|prior| prior >= slot) {
                return Err(Error::Invalid(
                    "expected strictly ordered eligible vector slots",
                ));
            }
            let node = self
                .nodes
                .get(slot as usize)
                .ok_or(Error::Invalid("unknown eligible vector slot"))?;
            if !node.deleted {
                best.offer(VectorHit {
                    slot,
                    score: self.exact_score_prepared(query, norm, slot),
                });
            }
            previous = Some(slot);
        }
        check()?;
        Ok(best.into_hits())
    }
    pub fn search_exact(
        &self,
        query: &[f32],
        k: usize,
        eligible: impl Fn(u32) -> bool,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Vec<VectorHit>> {
        validate_values(query, self.dim, self.metric)?;
        let mut best = ExactTopK::new(k)?;
        check()?;
        let norm = norm_squared(query);
        for i in 0..self.slots() {
            if i % 16 == 0 {
                check()?;
            }
            let slot = i as u32;
            if !self.nodes[i].deleted && eligible(slot) {
                best.offer(VectorHit {
                    slot,
                    score: self.exact_score_prepared(query, norm, slot),
                });
            }
        }
        check()?;
        Ok(best.into_hits())
    }
}
