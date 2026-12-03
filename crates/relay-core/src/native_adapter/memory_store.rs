//! Native memory records retain the unicode61 token sequence for exact FTS phrase matching.
use super::{
    voice_store::{View, key},
    *,
};
use crate::retrieval_text::tokenizer;
use crate::{MemoryEntry, MemoryHit, memory};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

const ENTRY: u8 = 0x3a;
const META: u8 = 0x3b;
// At most 1,024 lightweight ranking records, four rows of scan scratch and 16 returned records.
const SCRATCH: usize = 2 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Record {
    entry: MemoryEntry,
    tokens: Vec<String>,
}
#[derive(Default, Serialize, Deserialize)]
struct Collection {
    count: u32,
    dimensions: usize,
}

fn record_key(scope: &Scope, collection: &str, id: &str) -> Vec<u8> {
    let mut out = key(ENTRY, scope, &[collection]);
    out.extend_from_slice(id.as_bytes());
    out
}

fn batch_size(count: usize) -> Result<()> {
    if !(1..=memory::MAX_BATCH).contains(&count) {
        return Err(Error::Invalid("memory batch must contain 1 to 16 IDs"));
    }
    Ok(())
}

pub(super) fn write(
    shard: &NativeShard,
    scope: &Scope,
    request: MemoryRequest,
) -> Result<MemoryResult> {
    memory::storage_collection_name(request.collection())?;
    let mut view = View::new(shard, scope, SCRATCH)?;
    let meta = key(META, scope, &[request.collection()]);
    let mut info = view.get::<Collection>(&meta)?.unwrap_or_default();
    let condition = request.write_condition();
    let affected = match request {
        MemoryRequest::Upsert {
            collection,
            entries,
        }
        | MemoryRequest::Insert {
            collection,
            entries,
        }
        | MemoryRequest::Replace {
            collection,
            entries,
        } => {
            batch_size(entries.len())?;
            let mut seen = HashSet::new();
            let count = entries.len();
            for entry in entries {
                memory::name(&entry.id)?;
                if let Some(tag) = &entry.tag {
                    memory::name(tag)?;
                }
                if entry.text.is_empty()
                    || entry.text.len() > 4096
                    || !seen.insert(entry.id.clone())
                {
                    return Err(Error::Invalid(
                        "memory entries need unique IDs and 1 to 4096 bytes of text",
                    ));
                }
                memory::validate_stored_embedding(&collection, &entry.embedding)?;
                if info.count == 0 {
                    info.dimensions = entry.embedding.len();
                }
                if info.dimensions != entry.embedding.len() {
                    return Err(Error::Invalid("memory collection dimension mismatch"));
                }
                let k = record_key(scope, &collection, &entry.id);
                let exists = view.snapshot.get(&k).map_err(map_native)?.is_some();
                if condition.is_some_and(|required| required != exists) {
                    return Err(if exists {
                        Error::Conflict
                    } else {
                        Error::NotFound
                    });
                }
                if !exists {
                    if info.count >= memory::MAX_ENTRIES {
                        return Err(Error::Overloaded);
                    }
                    info.count += 1;
                }
                let tokens = tokenizer::tokens(&entry.text)?;
                view.put(k, &Record { entry, tokens })?;
            }
            count
        }
        MemoryRequest::Delete { collection, ids } => {
            batch_size(ids.len())?;
            let mut seen = HashSet::new();
            let mut count = 0;
            for id in ids {
                memory::name(&id)?;
                let k = record_key(scope, &collection, &id);
                if seen.insert(id) && view.snapshot.get(&k).map_err(map_native)?.is_some() {
                    view.batch.delete(k);
                    count += 1;
                }
            }
            info.count = info
                .count
                .checked_sub(count as u32)
                .ok_or_else(|| Error::Layout("invalid native memory count".into()))?;
            count
        }
        _ => return Err(Error::Invalid("expected a memory write")),
    };
    if affected > 0 {
        view.put(meta, &info)?;
    }
    view.commit(Priority::Bulk)?;
    Ok(MemoryResult::Applied { affected })
}

pub(super) fn read(
    shard: &NativeShard,
    scope: &Scope,
    request: MemoryRequest,
) -> Result<ReadReply<MemoryResult>> {
    memory::storage_collection_name(request.collection())?;
    let view = View::new(shard, scope, SCRATCH)?;
    match request {
        MemoryRequest::Info { collection } => {
            let info = view
                .get::<Collection>(&key(META, scope, &[&collection]))?
                .unwrap_or_default();
            Ok(view.reply(MemoryResult::Info {
                count: info.count,
                dimensions: (info.count > 0).then_some(info.dimensions),
            }))
        }
        MemoryRequest::Get { collection, ids } => {
            batch_size(ids.len())?;
            let mut entries = Vec::new();
            for id in ids {
                memory::name(&id)?;
                if let Some(record) = view.get::<Record>(&record_key(scope, &collection, &id))? {
                    entries.push(record.entry);
                }
            }
            Ok(view.reply(MemoryResult::Records { entries }))
        }
        MemoryRequest::Search {
            collection,
            text,
            embedding,
            tag,
            distance,
            limit,
        } => {
            if !(1..=16).contains(&limit) || (text.is_none() && embedding.is_none()) {
                return Err(Error::Invalid(
                    "memory search needs text or an embedding and limit 1 to 16",
                ));
            }
            if let Some(tag) = &tag {
                memory::name(tag)?;
            }
            if let Some(v) = &embedding {
                memory::validate_vector(v, distance)?;
                let info = view
                    .get::<Collection>(&key(META, scope, &[&collection]))?
                    .unwrap_or_default();
                if info.count > 0 && v.len() != info.dimensions {
                    return Err(Error::Invalid("memory query dimension mismatch"));
                }
            }
            let query = text
                .as_deref()
                .map(|s| -> Result<_> {
                    if s.len() > 256 || !s.chars().any(char::is_alphanumeric) {
                        return Err(Error::Invalid(
                            "memory search text must have 1 to 256 bytes and include a word",
                        ));
                    }
                    tokenizer::tokens(s)
                })
                .transpose()?;
            let mut hits = Vec::new();
            view.for_each(
                &key(ENTRY, scope, &[&collection]),
                memory::MAX_ENTRIES as usize,
                |_, value| {
                    let row: Record = serde_json::from_slice(value)?;
                    if tag.is_some() && row.entry.tag != tag {
                        return Ok(());
                    }
                    let lexical_match = query.as_ref().is_some_and(|q| {
                        !q.is_empty() && row.tokens.windows(q.len()).any(|part| part == q)
                    });
                    if lexical_match || embedding.is_some() {
                        let similarity = embedding
                            .as_ref()
                            .map(|v| memory::score(&row.entry.embedding, v, distance));
                        hits.push(MemoryHit {
                            id: row.entry.id,
                            text: String::new(),
                            tag: row.entry.tag,
                            lexical_match,
                            similarity,
                            rank: 0.0,
                        });
                    }
                    Ok(())
                },
            )?;
            memory::rank(&mut hits, embedding.is_some(), limit);
            for hit in &mut hits {
                hit.text = view
                    .get::<Record>(&record_key(scope, &collection, &hit.id))?
                    .ok_or_else(|| Error::Layout("missing memory search result".into()))?
                    .entry
                    .text;
            }
            Ok(view.reply(MemoryResult::Matches { hits }))
        }
        _ => Err(Error::Invalid("expected a memory read")),
    }
}
