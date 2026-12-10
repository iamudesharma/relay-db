use super::{Postings, TextHit, TextIndex, TextMode, TextQuery, tokenizer};
use crate::{Error, Result};
use std::collections::BTreeMap;

const MAX_QUERY_WORDS: usize = 128;
const MAX_EXPANSIONS: usize = 64;
const MAX_HITS: usize = 256;

impl TextQuery {
    /// Unicode61 tokens in order, suitable for explaining a lexical plan.
    pub fn analyzed_terms(&self) -> Result<Vec<String>> {
        self.scratch_bytes(1)?;
        if self.mode == TextMode::Identifier {
            return Err(Error::Invalid("identifier lookup uses the exact input"));
        }
        let words = tokenizer::tokens(&self.text)?;
        if words.is_empty() || words.len() > MAX_QUERY_WORDS {
            return Err(Error::Invalid("text query needs 1 to 128 analyzed tokens"));
        }
        Ok(words)
    }

    /// Conservative temporary charge for tokenization, ordered iterators, phrase
    /// offsets, up to 256-byte winner IDs, and their top-K slots.
    pub fn scratch_bytes(&self, k: usize) -> Result<usize> {
        if !(1..=MAX_HITS).contains(&k)
            || self.text.is_empty()
            || self.text.len() > 2048
            || self.text.contains('\0')
        {
            return Err(Error::Invalid(
                "expected 1 to 2048 bytes of query text and 1 to 256 hits",
            ));
        }
        if self.mode == TextMode::Identifier && self.text.len() > super::MAX_KEY {
            return Err(Error::Invalid("exact identifier is too long"));
        }
        let analysis = if self.mode == TextMode::Identifier {
            512
        } else {
            96 * 1024 + MAX_QUERY_WORDS * 192 + self.text.len() * 48
        };
        Ok(analysis + k * (super::MAX_KEY + 64))
    }
}

impl TextIndex {
    /// `allow` checks eligibility in the same snapshot. `check` checks the
    /// caller's deadline, cancellation and current authority throughout execution.
    pub fn search(
        &self,
        query: &TextQuery,
        k: usize,
        allow: impl FnMut(&str) -> bool,
        check: impl FnMut() -> Result<()>,
    ) -> Result<Vec<TextHit>> {
        self.search_bounded(query, k, usize::MAX, usize::MAX, allow, check)
    }

    pub fn search_bounded(
        &self,
        query: &TextQuery,
        k: usize,
        scratch_bytes: usize,
        max_visits: usize,
        allow: impl FnMut(&str) -> bool,
        check: impl FnMut() -> Result<()>,
    ) -> Result<Vec<TextHit>> {
        self.search_bounded_count(query, k, scratch_bytes, max_visits, allow, check)
            .map(|(hits, _)| hits)
    }

    pub(crate) fn search_bounded_count(
        &self,
        query: &TextQuery,
        k: usize,
        scratch_bytes: usize,
        max_visits: usize,
        mut allow: impl FnMut(&str) -> bool,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<(Vec<TextHit>, usize)> {
        check()?;
        if query.scratch_bytes(k)? > scratch_bytes {
            return Err(Error::Overloaded);
        }
        let mut top = Vec::with_capacity(k);
        let mut found = 0;
        if query.mode == TextMode::Identifier {
            if let Some(postings) = self.exact.get(query.text.as_str()) {
                for (i, (n, ())) in postings.iter().enumerate() {
                    if i >= max_visits {
                        return Err(Error::Overloaded);
                    }
                    if i % 32 == 0 {
                        check()?;
                    }
                    let id = &self.docs[n].id;
                    if allow(id) {
                        found += 1;
                        keep(&mut top, k, id, 1.0);
                    }
                }
            }
            check()?;
            return Ok((top, found));
        }

        let words = query.analyzed_terms()?;
        let mut lists: Vec<&Postings> = Vec::new();
        let mut phrase = Vec::new();
        if query.mode == TextMode::Prefix {
            if words.len() != 1 {
                return Err(Error::Invalid("prefix requires one analyzed token"));
            }
            let prefix = &words[0];
            for (word, postings) in self
                .postings
                .range(std::sync::Arc::<str>::from(prefix.as_str())..)
            {
                if !word.starts_with(prefix) {
                    break;
                }
                if lists.len() == MAX_EXPANSIONS {
                    return Err(Error::Overloaded);
                }
                lists.push(postings);
            }
        } else {
            let mut by_word = BTreeMap::new();
            for word in &words {
                if let Some(postings) = self.postings.get(word.as_str()) {
                    let pos = *by_word.entry(word).or_insert_with(|| {
                        lists.push(postings);
                        lists.len() - 1
                    });
                    if query.mode == TextMode::Phrase {
                        phrase.push(pos);
                    }
                } else if query.mode != TextMode::Terms {
                    check()?;
                    return Ok((top, found));
                }
            }
        }
        let n = self.docs.len() as f64;
        let idf: Vec<_> = lists
            .iter()
            .map(|p| {
                let df = p.len() as f64;
                ((n - df + 0.5) / (df + 0.5)).ln_1p()
            })
            .collect();
        let mean_length = self.total_words as f64 / n.max(1.0);
        if matches!(query.mode, TextMode::All | TextMode::Phrase) {
            // Walk the shortest required term. The remaining lists provide
            // ordered membership tests, so common-term postings need not be read.
            let anchor = lists
                .iter()
                .min_by_key(|p| p.len())
                .expect("required terms");
            let mut positions = vec![&[][..]; lists.len()];
            for (i, (&number, _)) in anchor.iter().enumerate() {
                if i >= max_visits {
                    return Err(Error::Overloaded);
                }
                if i.is_multiple_of(32) {
                    check()?;
                }
                let doc = &self.docs[&number];
                if !allow(&doc.id) {
                    continue;
                }
                let norm = length_norm(doc.words, mean_length);
                let mut score = 0.0;
                let mut matched = true;
                for (i, postings) in lists.iter().enumerate() {
                    let Some(term) = postings.get(number) else {
                        matched = false;
                        break;
                    };
                    positions[i] = term.offsets();
                    score += bm25(positions[i].len(), idf[i], norm);
                }
                if matched && (phrase.is_empty() || has_phrase(&positions, &phrase)) {
                    found += 1;
                    keep(&mut top, k, &doc.id, score);
                }
            }
            check()?;
            return Ok((top, found));
        }
        let mut cursors: Vec<_> = lists.iter().map(|p| p.iter().peekable()).collect();
        let mut visited = 0usize;
        while let Some(number) = cursors
            .iter_mut()
            .filter_map(|c| c.peek().map(|(n, _)| **n))
            .min()
        {
            if visited >= max_visits {
                return Err(Error::Overloaded);
            }
            if visited.is_multiple_of(32) {
                check()?;
            }
            visited += 1;
            let doc = &self.docs[&number];
            let eligible = allow(&doc.id);
            let norm = length_norm(doc.words, mean_length);
            let mut score = 0.0;
            for (i, cursor) in cursors.iter_mut().enumerate() {
                if let Some((_, term_positions)) = cursor.next_if(|(n, _)| **n == number)
                    && eligible
                {
                    score += bm25(term_positions.offsets().len(), idf[i], norm);
                }
            }
            if !eligible {
                continue;
            }
            found += 1;
            keep(&mut top, k, &doc.id, score);
        }
        check()?;
        Ok((top, found))
    }
}

fn length_norm(words: usize, mean: f64) -> f64 {
    1.2 * (0.25 + 0.75 * words as f64 / mean)
}

fn bm25(freq: usize, idf: f64, norm: f64) -> f64 {
    let tf = freq as f64;
    idf * (tf * 2.2 / (tf + norm))
}

fn has_phrase(positions: &[&[u16]], order: &[usize]) -> bool {
    match order {
        [_] => return true,
        &[first, second] => {
            let start = positions[first];
            let end = positions[second];
            if first == second {
                return start
                    .windows(2)
                    .any(|pair| pair[0].checked_add(1) == Some(pair[1]));
            }
            return if start.len() <= end.len() {
                start.iter().any(|&pos| {
                    pos.checked_add(1)
                        .is_some_and(|next| end.binary_search(&next).is_ok())
                })
            } else {
                end.iter().any(|&pos| {
                    pos.checked_sub(1)
                        .is_some_and(|prev| start.binary_search(&prev).is_ok())
                })
            };
        }
        _ => {}
    }
    let (anchor_offset, &anchor) = order
        .iter()
        .enumerate()
        .min_by_key(|&(_, &term)| positions[term].len())
        .expect("phrase has at least one term");
    // A match starting at s has its anchor at s + anchor_offset.
    positions[anchor].iter().any(|&position| {
        position
            .checked_sub(anchor_offset as u16)
            .is_some_and(|start| {
                order.iter().enumerate().all(|(offset, &term)| {
                    offset == anchor_offset
                        || start
                            .checked_add(offset as u16)
                            .is_some_and(|next| positions[term].binary_search(&next).is_ok())
                })
            })
    })
}

fn keep(hits: &mut Vec<TextHit>, k: usize, id: &str, score: f64) {
    let rank =
        hits.partition_point(|h| h.score > score || (h.score == score && h.id.as_str() < id));
    if rank < k {
        if hits.len() == k {
            hits.pop();
        }
        hits.insert(
            rank,
            TextHit {
                id: id.to_owned(),
                score,
            },
        );
    }
}
