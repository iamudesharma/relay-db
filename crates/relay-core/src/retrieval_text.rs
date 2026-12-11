//! A rebuildable positional inverted index for one authorized collection and snapshot.
use crate::{Error, Result};
use posting::{PositionList, SortedList};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

mod posting;
pub(crate) use posting::allocation;
mod search;
#[cfg(test)]
mod tests;
pub(crate) mod tokenizer;

type Postings = SortedList<PositionList>;
type Dictionary<T> = BTreeMap<Arc<str>, SortedList<T>>;

// Per-entry allowance for an amortized B-tree node, its edges, and allocator rounding.
const KEY_TREE_BYTES: usize = 160;

fn dict_key_bytes(key: &str) -> usize {
    KEY_TREE_BYTES + allocation(key.len() + 2 * size_of::<usize>())
}

fn insert_posting<T>(
    map: &mut Dictionary<T>,
    key: &str,
    row: u32,
    value: T,
    bytes: &mut usize,
) -> Arc<str> {
    let key = if let Some((key, _)) = map.get_key_value(key) {
        Arc::clone(key)
    } else {
        *bytes += dict_key_bytes(key);
        Arc::from(key)
    };
    let list = map.entry(Arc::clone(&key)).or_default();
    let old = list.bytes();
    list.insert(row, value);
    *bytes += list.bytes() - old;
    key
}

fn remove_posting<T>(map: &mut Dictionary<T>, key: &str, row: u32, bytes: &mut usize) {
    if let Some(list) = map.get_mut(key)
        && list.remove(row)
        && list.is_empty()
    {
        *bytes -= dict_key_bytes(key) + list.bytes();
        map.remove(key);
    }
}

fn posting_growth<T>(map: &Dictionary<T>, key: &str, old: Option<u32>) -> (usize, usize) {
    if let Some(list) = map.get(key) {
        if old.is_some_and(|row| list.get(row).is_some()) {
            return (0, 0);
        }
        return list.incoming();
    }
    (dict_key_bytes(key) + allocation(size_of::<(u32, T)>()), 0)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct TextMemory {
    pub documents_bytes: usize,
    pub term_dictionary_bytes: usize,
    pub posting_lists_bytes: usize,
    pub positions_bytes: usize,
    pub reverse_bytes: usize,
    pub identifiers_bytes: usize,
    pub peak_analysis_allowance_bytes: usize,
}

impl TextMemory {
    pub fn retained_bytes(self) -> usize {
        self.documents_bytes
            + self.term_dictionary_bytes
            + self.posting_lists_bytes
            + self.positions_bytes
            + self.reverse_bytes
            + self.identifiers_bytes
    }
}

#[derive(Clone, Copy)]
struct DocumentMemory {
    record: usize,
    reverse: usize,
    positions: usize,
}

impl DocumentMemory {
    fn new(terms: usize, identifiers: usize, positions: usize) -> Self {
        Self {
            // Both document maps share the key charged by the exact dictionary.
            record: 2 * KEY_TREE_BYTES,
            reverse: allocation(terms * size_of::<Arc<str>>())
                + allocation(identifiers * size_of::<Arc<str>>()),
            positions,
        }
    }

    fn charge(self, mem: &mut TextMemory, add: bool) {
        if add {
            mem.documents_bytes += self.record;
            mem.reverse_bytes += self.reverse;
            mem.positions_bytes += self.positions;
        } else {
            mem.documents_bytes -= self.record;
            mem.reverse_bytes -= self.reverse;
            mem.positions_bytes -= self.positions;
        }
    }

    fn total(self) -> usize {
        self.record + self.reverse + self.positions
    }
}
const MAX_TEXT: usize = 32 * 1024;
const MAX_IDENTIFIERS: usize = 32;
const MAX_KEY: usize = 256;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TextMode {
    #[default]
    Terms,
    All,
    Phrase,
    Prefix,
    Identifier,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextQuery {
    pub text: String,
    #[serde(default)]
    pub mode: TextMode,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TextHit {
    pub id: String,
    pub score: f64,
}

struct IndexedDocument {
    id: Arc<str>,
    words: usize,
    terms: Vec<Arc<str>>,
    identifiers: Vec<Arc<str>>,
    memory: DocumentMemory,
}

/// Each instance indexes exactly one tenant, partition and collection.
pub struct TextIndex {
    docs: BTreeMap<u32, IndexedDocument>,
    by_id: BTreeMap<Arc<str>, u32>,
    postings: Dictionary<PositionList>,
    exact: Dictionary<()>,
    next: u32,
    total_words: usize,
    term_list_and_key_bytes: usize,
    memory: TextMemory,
    max_bytes: usize,
}

impl TextIndex {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            docs: BTreeMap::new(),
            by_id: BTreeMap::new(),
            postings: BTreeMap::new(),
            exact: BTreeMap::new(),
            next: 0,
            total_words: 0,
            term_list_and_key_bytes: 0,
            memory: TextMemory::default(),
            max_bytes,
        }
    }

    /// Conservative retained allocation charge, excluding the fixed-size empty index.
    pub fn memory_bytes(&self) -> usize {
        self.memory.retained_bytes() + self.term_list_and_key_bytes
    }

    pub fn memory_breakdown(&self) -> TextMemory {
        let mut mem = self.memory;
        for (term, postings) in &self.postings {
            mem.term_dictionary_bytes += dict_key_bytes(term);
            mem.posting_lists_bytes += postings.bytes();
        }
        mem
    }

    pub fn len(&self) -> usize {
        self.docs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    /// All fallible validation and budget checks precede removing a previous version.
    pub fn upsert(&mut self, id: &str, body: &str, identifiers: &[String]) -> Result<()> {
        self.upsert_checked(id, body, identifiers, || Ok(()))
    }

    pub fn upsert_checked(
        &mut self,
        id: &str,
        body: &str,
        identifiers: &[String],
        check: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        self.upsert_checked_in(id, body, identifiers, self.max_bytes, check)
    }

    pub(crate) fn upsert_checked_in(
        &mut self,
        id: &str,
        body: &str,
        identifiers: &[String],
        remaining: usize,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let budget = remaining.min(self.max_bytes);
        check()?;
        fn valid_key(key: &str) -> bool {
            !key.is_empty() && key.len() <= MAX_KEY && !key.contains('\0')
        }
        if !valid_key(id)
            || body.len() > MAX_TEXT
            || body.contains('\0')
            || identifiers.len() > MAX_IDENTIFIERS
            || !identifiers.iter().all(|s| valid_key(s))
        {
            return Err(Error::Invalid(
                "invalid text record, identifier, or text size",
            ));
        }
        let aliases: BTreeSet<&str> = std::iter::once(id)
            .chain(identifiers.iter().map(String::as_str))
            .collect();
        // One analyzer and one bounded document at a time. Reserve for token strings,
        // position lists, term-tree entries and transient token buffers.
        let scratch =
            64 * 1024 + body.len() * 96 + aliases.iter().map(|s| 96 + s.len()).sum::<usize>();
        if self.memory_bytes().saturating_add(scratch) > budget {
            return Err(Error::Overloaded);
        }
        let tokens = if body.is_empty() {
            Vec::new()
        } else {
            tokenizer::tokens(body)?
        };
        let words = tokens.len();
        let mut prepared: BTreeMap<String, Vec<u16>> = BTreeMap::new();
        for (i, token) in tokens.into_iter().enumerate() {
            if i.is_multiple_of(128) {
                check()?;
            }
            prepared
                .entry(token)
                .or_default()
                .push(u16::try_from(i).map_err(|_| Error::Overloaded)?);
        }
        let prepared: Vec<_> = prepared
            .into_iter()
            .map(|(key, offsets)| (key, PositionList::from(offsets)))
            .collect();
        let old = self.by_id.get(id).copied();
        let memory = DocumentMemory::new(
            prepared.len(),
            aliases.len(),
            prepared
                .iter()
                .map(|(_, offsets)| offsets.heap_bytes())
                .sum(),
        );
        let old_memory = old.map_or(0, |n| self.docs[&n].memory.total());
        let growth = prepared
            .iter()
            .map(|(key, _)| posting_growth(&self.postings, key, old))
            .chain(
                aliases
                    .iter()
                    .map(|key| posting_growth(&self.exact, key, old)),
            );
        let (retained_growth, temporary_growth) = growth
            .fold((0usize, 0usize), |(sum, peak), (added, temporary)| {
                (sum + added, peak.max(temporary))
            });
        if self
            .memory_bytes()
            .saturating_sub(old_memory)
            .saturating_add(memory.total())
            .saturating_add(retained_growth)
            .saturating_add(scratch)
            .saturating_add(temporary_growth)
            > budget
        {
            return Err(Error::Overloaded);
        }
        check()?;
        let number = if let Some(n) = old {
            self.remove(id);
            n
        } else {
            let n = self.next;
            self.next = n.checked_add(1).ok_or(Error::Overloaded)?;
            n
        };
        let mut terms = Vec::with_capacity(prepared.len());
        terms.extend(prepared.into_iter().map(|(term, offsets)| {
            insert_posting(
                &mut self.postings,
                &term,
                number,
                offsets,
                &mut self.term_list_and_key_bytes,
            )
        }));
        let mut identifiers = Vec::with_capacity(aliases.len());
        identifiers.extend(aliases.into_iter().map(|alias| {
            insert_posting(
                &mut self.exact,
                alias,
                number,
                (),
                &mut self.memory.identifiers_bytes,
            )
        }));
        self.total_words += words;
        self.memory.peak_analysis_allowance_bytes =
            self.memory.peak_analysis_allowance_bytes.max(scratch);
        memory.charge(&mut self.memory, true);
        let (id, _) = self
            .exact
            .get_key_value(id)
            .expect("identifier includes document ID");
        self.by_id.insert(Arc::clone(id), number);
        self.docs.insert(
            number,
            IndexedDocument {
                id: Arc::clone(id),
                words,
                terms,
                identifiers,
                memory,
            },
        );
        Ok(())
    }

    pub fn remove(&mut self, id: &str) -> bool {
        let Some(number) = self.by_id.remove(id) else {
            return false;
        };
        let doc = self
            .docs
            .remove(&number)
            .expect("document and inverted map agree");
        for term in doc.terms {
            remove_posting(
                &mut self.postings,
                &term,
                number,
                &mut self.term_list_and_key_bytes,
            );
        }
        for identifier in doc.identifiers {
            remove_posting(
                &mut self.exact,
                &identifier,
                number,
                &mut self.memory.identifiers_bytes,
            );
        }
        doc.memory.charge(&mut self.memory, false);
        self.total_words -= doc.words;
        true
    }

    /// Validate both index directions, positional bounds and collection statistics.
    pub fn verify(&self) -> Result<()> {
        self.verify_checked(|| Ok(()))
    }

    pub fn verify_checked(&self, mut check: impl FnMut() -> Result<()>) -> Result<()> {
        let invalid = || Error::Layout("inconsistent full-text index".into());
        if self.by_id.len() != self.docs.len() || self.memory_bytes() > self.max_bytes {
            return Err(invalid());
        }
        let mut words = 0;
        let mut mem = TextMemory::default();
        let mut edges = 0;
        let mut aliases = 0;
        for (number, doc) in &self.docs {
            check()?;
            if self.by_id.get(doc.id.as_ref()) != Some(number)
                || !self
                    .exact
                    .get_key_value(doc.id.as_ref())
                    .is_some_and(|(id, list)| {
                        Arc::ptr_eq(id, &doc.id) && list.get(*number).is_some()
                    })
            {
                return Err(invalid());
            }
            let mut seen = vec![false; doc.words];
            let mut position_bytes = 0;
            for term in &doc.terms {
                let positions = self
                    .postings
                    .get(term)
                    .and_then(|p| p.get(*number))
                    .ok_or_else(invalid)?;
                position_bytes += positions.heap_bytes();
                let positions = positions.offsets();
                if positions.is_empty() || !positions.is_sorted_by(|a, b| a < b) {
                    return Err(invalid());
                }
                for &pos in positions {
                    let used = seen.get_mut(usize::from(pos)).ok_or_else(invalid)?;
                    if std::mem::replace(used, true) {
                        return Err(invalid());
                    }
                }
                edges += 1;
            }
            if seen.contains(&false)
                || !doc.identifiers.is_sorted_by(|a, b| a < b)
                || !doc
                    .identifiers
                    .iter()
                    .all(|i| self.exact.get(i).is_some_and(|v| v.get(*number).is_some()))
            {
                return Err(invalid());
            }
            aliases += doc.identifiers.len();
            words += doc.words;
            DocumentMemory::new(
                doc.terms.capacity(),
                doc.identifiers.capacity(),
                position_bytes,
            )
            .charge(&mut mem, true);
        }
        let posting_count = self.postings.iter().try_fold(0usize, |sum, (key, p)| {
            mem.term_dictionary_bytes += dict_key_bytes(key);
            mem.posting_lists_bytes += p.bytes();
            check()?;
            if p.is_empty() {
                return Err(invalid());
            }
            Ok(sum + p.len())
        })?;
        let alias_count = self.exact.iter().try_fold(0usize, |sum, (key, p)| {
            mem.identifiers_bytes += dict_key_bytes(key) + p.bytes();
            check()?;
            if p.is_empty() {
                return Err(invalid());
            }
            Ok(sum + p.len())
        })?;
        if words != self.total_words
            || mem.retained_bytes() != self.memory_bytes()
            || edges != posting_count
            || aliases != alias_count
        {
            return Err(invalid());
        }
        Ok(())
    }
}
