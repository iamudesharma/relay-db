#[cfg(feature = "sqlite-backend")]
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
#[cfg(feature = "sqlite-backend")]
use sha2::{Digest, Sha256};

#[cfg(feature = "sqlite-backend")]
use crate::storage::Scope;
use crate::{Error, Result};

#[cfg(feature = "sqlite-backend")]
pub(crate) const MIGRATION: &str = "
CREATE TABLE memory_entries(
    row_id INTEGER PRIMARY KEY, tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL,
    collection TEXT NOT NULL, id TEXT NOT NULL, text TEXT NOT NULL, tag TEXT,
    embedding BLOB NOT NULL, UNIQUE(tenant_id,partition_id,collection,id)
) STRICT;
CREATE INDEX memory_by_scope_tag ON memory_entries(tenant_id,partition_id,collection,tag);
CREATE VIRTUAL TABLE memory_terms USING fts5(scope, text, tokenize='unicode61');
";

const MAX_DIMENSIONS: usize = 512;
pub(crate) const MAX_ENTRIES: u32 = 1024;
pub(crate) const MAX_BATCH: usize = 16;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryEntry {
    pub id: String,
    pub text: String,
    pub tag: Option<String>,
    pub embedding: Vec<f32>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Distance {
    #[default]
    Cosine,
    Dot,
    Euclidean,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemoryRequest {
    Info {
        collection: String,
    },
    Get {
        collection: String,
        ids: Vec<String>,
    },
    Upsert {
        collection: String,
        entries: Vec<MemoryEntry>,
    },
    Insert {
        collection: String,
        entries: Vec<MemoryEntry>,
    },
    Replace {
        collection: String,
        entries: Vec<MemoryEntry>,
    },
    Delete {
        collection: String,
        ids: Vec<String>,
    },
    Search {
        collection: String,
        text: Option<String>,
        embedding: Option<Vec<f32>>,
        tag: Option<String>,
        #[serde(default)]
        distance: Distance,
        limit: u32,
    },
}

impl MemoryRequest {
    pub(crate) fn collection(&self) -> &str {
        match self {
            Self::Info { collection }
            | Self::Get { collection, .. }
            | Self::Upsert { collection, .. }
            | Self::Insert { collection, .. }
            | Self::Replace { collection, .. }
            | Self::Delete { collection, .. }
            | Self::Search { collection, .. } => collection,
        }
    }

    pub(crate) fn set_collection(&mut self, name: String) {
        match self {
            Self::Info { collection }
            | Self::Get { collection, .. }
            | Self::Upsert { collection, .. }
            | Self::Insert { collection, .. }
            | Self::Replace { collection, .. }
            | Self::Delete { collection, .. }
            | Self::Search { collection, .. } => *collection = name,
        }
    }

    pub(crate) fn write_condition(&self) -> Option<bool> {
        match self {
            Self::Insert { .. } => Some(false),
            Self::Replace { .. } => Some(true),
            _ => None,
        }
    }

    pub(crate) fn validate_vectors(&self) -> Result<()> {
        match self {
            Self::Upsert { entries, .. }
            | Self::Insert { entries, .. }
            | Self::Replace { entries, .. } => {
                for entry in entries {
                    validate_stored_embedding(self.collection(), &entry.embedding)?;
                }
            }
            Self::Search {
                embedding: Some(values),
                distance,
                ..
            } => validate_vector(values, *distance)?,
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        let owned = match self {
            Self::Info { collection } => collection.capacity(),
            Self::Get { collection, ids } | Self::Delete { collection, ids } => {
                collection.capacity()
                    + ids.capacity() * size_of::<String>()
                    + ids.iter().map(String::capacity).sum::<usize>()
            }
            Self::Upsert {
                collection,
                entries,
            }
            | Self::Insert {
                collection,
                entries,
            }
            | Self::Replace {
                collection,
                entries,
            } => {
                collection.capacity()
                    + entries.capacity() * size_of::<MemoryEntry>()
                    + entries
                        .iter()
                        .map(|entry| {
                            entry.id.capacity()
                                + entry.text.capacity()
                                + entry.tag.as_ref().map_or(0, String::capacity)
                                + entry.embedding.capacity() * size_of::<f32>()
                        })
                        .sum::<usize>()
            }
            Self::Search {
                collection,
                text,
                embedding,
                tag,
                ..
            } => {
                collection.capacity()
                    + text.as_ref().map_or(0, String::capacity)
                    + tag.as_ref().map_or(0, String::capacity)
                    + embedding
                        .as_ref()
                        .map_or(0, |v| v.capacity() * size_of::<f32>())
            }
        };
        size_of::<Self>() + owned
    }

    pub(crate) fn is_read(&self) -> bool {
        matches!(
            self,
            Self::Info { .. } | Self::Search { .. } | Self::Get { .. }
        )
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MemoryHit {
    pub id: String,
    pub text: String,
    pub tag: Option<String>,
    pub similarity: Option<f64>,
    pub lexical_match: bool,
    pub rank: f64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MemoryResult {
    Info {
        count: u32,
        dimensions: Option<usize>,
    },
    Records {
        entries: Vec<MemoryEntry>,
    },
    Applied {
        affected: usize,
    },
    Matches {
        hits: Vec<MemoryHit>,
    },
}

pub(crate) fn name(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 128 || value.contains('\0') {
        return Err(Error::Invalid("invalid memory identifier"));
    }
    Ok(())
}

pub(crate) const AGENT_MEMORY_PREFIX: &str = "\0agent_memory_v1/";

pub(crate) fn storage_collection_name(collection: &str) -> Result<()> {
    name(
        collection
            .strip_prefix(AGENT_MEMORY_PREFIX)
            .unwrap_or(collection),
    )
}

#[cfg(feature = "sqlite-backend")]
fn retention_horizon(collection: &str) -> Result<Option<i64>> {
    if collection.starts_with(AGENT_MEMORY_PREFIX) {
        return crate::agent_retention::now_ms().map(Some);
    }
    Ok(None)
}

pub(crate) fn validate_stored_embedding(collection: &str, vector: &[f32]) -> Result<()> {
    if collection.starts_with(AGENT_MEMORY_PREFIX) && vector.is_empty() {
        // Explicit lexical-only memory has no model-generated embedding.
        return Ok(());
    }
    validate_vector(vector, Distance::Cosine)
}

#[cfg(feature = "sqlite-backend")]
fn scope_token(scope: &Scope, collection: &str) -> String {
    let mut hash = Sha256::new();
    for key in [&scope.tenant, &scope.partition, collection] {
        hash.update(key.as_bytes());
        hash.update([0]);
    }
    hex::encode(hash.finalize())
}

pub(crate) fn validate_vector(vector: &[f32], distance: Distance) -> Result<()> {
    if !(1..=MAX_DIMENSIONS).contains(&vector.len())
        || vector.iter().any(|value| !value.is_finite())
        || (matches!(distance, Distance::Cosine) && vector.iter().all(|value| *value == 0.0))
    {
        return Err(Error::Invalid(
            "memory embedding must be finite, nonempty, and at most 512 dimensions",
        ));
    }
    Ok(())
}

/// Higher scores always rank first. Euclidean similarity is negative distance.
pub fn exact_similarity(left: &[f32], right: &[f32], distance: Distance) -> Result<f64> {
    validate_vector(left, distance)?;
    validate_vector(right, distance)?;
    if left.len() != right.len() {
        return Err(Error::Invalid("memory embedding dimension mismatch"));
    }
    Ok(score(left, right, distance))
}

pub(crate) fn score(left: &[f32], right: &[f32], distance: Distance) -> f64 {
    let pairs = left
        .iter()
        .zip(right)
        .map(|(&a, &b)| (f64::from(a), f64::from(b)));
    match distance {
        Distance::Dot => pairs.map(|(a, b)| a * b).sum(),
        Distance::Euclidean => -pairs.map(|(a, b)| (a - b) * (a - b)).sum::<f64>().sqrt(),
        Distance::Cosine => {
            let (dot, l, r) = pairs.fold((0.0, 0.0, 0.0), |(dot, l, r), (a, b)| {
                (dot + a * b, l + a * a, r + b * b)
            });
            if l == 0.0 || r == 0.0 {
                0.0
            } else {
                dot / (l * r).sqrt()
            }
        }
    }
}

#[cfg(feature = "sqlite-backend")]
fn upsert(
    db: &Connection,
    scope: &Scope,
    collection: &str,
    entries: Vec<MemoryEntry>,
    must_exist: Option<bool>,
) -> Result<usize> {
    if !(1..=MAX_BATCH).contains(&entries.len()) {
        return Err(Error::Invalid("memory batch must contain 1 to 16 entries"));
    }
    let (mut count, dimensions): (u32, Option<u32>) = db.query_row(
        "SELECT count(*),max(length(embedding))/4 FROM memory_entries WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3",
        params![scope.tenant,scope.partition,collection], |row| Ok((row.get(0)?,row.get(1)?)),
    )?;
    let dimensions =
        dimensions.map_or(entries[0].embedding.len(), |dimensions| dimensions as usize);
    let token = scope_token(scope, collection);
    let mut seen = std::collections::HashSet::new();
    let horizon = retention_horizon(collection)?;
    for entry in &entries {
        name(&entry.id)?;
        if let Some(tag) = &entry.tag {
            name(tag)?;
        }
        if entry.text.is_empty() || entry.text.len() > 4096 || !seen.insert(&entry.id) {
            return Err(Error::Invalid(
                "memory entries need unique IDs and 1 to 4096 bytes of text",
            ));
        }
        validate_stored_embedding(collection, &entry.embedding)?;
        if entry.embedding.len() != dimensions {
            return Err(Error::Invalid("memory collection dimension mismatch"));
        }
        let prior = db
            .query_row(
                "SELECT agent_retention_until_ms FROM memory_entries
             WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND id=?4",
                params![scope.tenant, scope.partition, collection, entry.id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()?;
        let retained = prior.flatten();
        let expired = retained
            .zip(horizon)
            .is_some_and(|(until, now)| until <= now);
        let exists = prior.is_some() && !expired;
        if must_exist.is_some_and(|required| required != exists) {
            return Err(if exists {
                Error::Conflict
            } else {
                Error::NotFound
            });
        }
        let text = if exists && let Some(until) = retained {
            let mut metadata: serde_json::Value = serde_json::from_str(&entry.text)?;
            let body = metadata
                .as_object_mut()
                .ok_or(Error::Invalid("agent memory requires metadata"))?;
            body.insert("retention_until_ms".into(), serde_json::json!(until));
            let retained_text = serde_json::to_string(&metadata)?;
            if retained_text.len() > 4096 {
                return Err(Error::Invalid(
                    "memory entries need at most 4096 bytes of text",
                ));
            }
            std::borrow::Cow::Owned(retained_text)
        } else {
            std::borrow::Cow::Borrowed(entry.text.as_str())
        };
        if prior.is_none() {
            count += 1;
            if count > MAX_ENTRIES {
                return Err(Error::Overloaded);
            }
        }
        let bytes = entry
            .embedding
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<_>>();
        let row: i64 = db.query_row(
            "INSERT INTO memory_entries(tenant_id,partition_id,collection,id,text,tag,embedding) VALUES (?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(tenant_id,partition_id,collection,id) DO UPDATE SET text=excluded.text, tag=excluded.tag, embedding=excluded.embedding
             RETURNING row_id",
            params![scope.tenant,scope.partition,collection,entry.id,text.as_ref(),entry.tag,bytes], |row| row.get(0),
        )?;
        if prior.is_some() {
            db.execute("DELETE FROM memory_terms WHERE rowid=?1", [row])?;
        }
        db.execute(
            "INSERT INTO memory_terms(rowid,scope,text) VALUES (?1,?2,?3)",
            params![row, token, text.as_ref()],
        )?;
    }
    Ok(entries.len())
}

#[cfg(feature = "sqlite-backend")]
fn delete(db: &Connection, scope: &Scope, collection: &str, ids: Vec<String>) -> Result<usize> {
    if !(1..=MAX_BATCH).contains(&ids.len()) {
        return Err(Error::Invalid("memory batch must contain 1 to 16 IDs"));
    }
    let mut deleted = 0;
    for id in ids {
        name(&id)?;
        let row: Option<i64> = db.query_row(
            "DELETE FROM memory_entries WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND id=?4 RETURNING row_id",
            params![scope.tenant,scope.partition,collection,id], |row| row.get(0),
        ).optional()?;
        if let Some(row) = row {
            db.execute("DELETE FROM memory_terms WHERE rowid=?1", [row])?;
            deleted += 1;
        }
    }
    Ok(deleted)
}

#[cfg(feature = "sqlite-backend")]
fn get(
    db: &Connection,
    scope: &Scope,
    collection: &str,
    ids: Vec<String>,
) -> Result<Vec<MemoryEntry>> {
    if !(1..=MAX_BATCH).contains(&ids.len()) {
        return Err(Error::Invalid("memory batch must contain 1 to 16 IDs"));
    }
    let mut statement = db.prepare(
        "SELECT text,tag,embedding FROM memory_entries
         WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND id=?4
         AND (?5 IS NULL OR agent_retention_until_ms IS NULL OR agent_retention_until_ms>?5)",
    )?;
    let horizon = retention_horizon(collection)?;
    let mut output = Vec::with_capacity(ids.len());
    for id in ids {
        name(&id)?;
        let result = statement
            .query_row(
                params![scope.tenant, scope.partition, collection, id, horizon],
                |row| Ok((row.get(0)?, row.get(1)?, row.get::<_, Vec<u8>>(2)?)),
            )
            .optional()?;
        if let Some((text, tag, bytes)) = result {
            output.push(MemoryEntry {
                id,
                text,
                tag,
                embedding: if bytes.is_empty() && collection.starts_with(AGENT_MEMORY_PREFIX) {
                    vec![]
                } else {
                    decode_embedding(&bytes)?
                },
            });
        }
    }
    Ok(output)
}

#[cfg(feature = "sqlite-backend")]
fn decode_embedding(bytes: &[u8]) -> Result<Vec<f32>> {
    let (values, remainder) = bytes.as_chunks::<4>();
    if !remainder.is_empty() || !(1..=MAX_DIMENSIONS).contains(&values.len()) {
        return Err(Error::Layout("invalid memory embedding length".into()));
    }
    Ok(values.iter().copied().map(f32::from_le_bytes).collect())
}

#[cfg(feature = "sqlite-backend")]
fn search(db: &Connection, scope: &Scope, request: MemoryRequest) -> Result<Vec<MemoryHit>> {
    let MemoryRequest::Search {
        collection,
        text,
        embedding,
        tag,
        distance,
        limit,
    } = request
    else {
        return Err(Error::Invalid("expected memory search"));
    };
    if !(1..=16).contains(&limit) || (text.is_none() && embedding.is_none()) {
        return Err(Error::Invalid(
            "memory search needs text or an embedding and limit 1 to 16",
        ));
    }
    if let Some(tag) = &tag {
        name(tag)?;
    }
    if let Some(query) = &embedding {
        validate_vector(query, distance)?;
        let dimensions: Option<u32> = db.query_row(
            "SELECT length(embedding)/4 FROM memory_entries WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 LIMIT 1",
            params![scope.tenant,scope.partition,collection], |row| row.get(0),
        ).optional()?;
        if dimensions.is_some_and(|dimension| dimension as usize != query.len()) {
            return Err(Error::Invalid("memory query dimension mismatch"));
        }
    }
    let mut lexical = std::collections::HashSet::new();
    if let Some(text) = text {
        if text.len() > 256 || !text.chars().any(char::is_alphanumeric) {
            return Err(Error::Invalid(
                "memory search text must have 1 to 256 bytes and include a word",
            ));
        }
        let expression = format!(
            "scope : \"{}\" AND text : \"{}\"",
            scope_token(scope, &collection),
            text.replace('"', "\"\"")
        );
        let mut matches = db.prepare(
            "SELECT e.row_id FROM memory_terms JOIN memory_entries e ON e.row_id=memory_terms.rowid
             WHERE memory_terms MATCH ?1 AND e.tenant_id=?2 AND e.partition_id=?3 AND e.collection=?4
             AND (?5 IS NULL OR e.tag=?5) LIMIT 1024",
        )?;
        for row in matches.query_map(
            params![expression, scope.tenant, scope.partition, collection, tag],
            |row| row.get::<_, i64>(0),
        )? {
            lexical.insert(row?);
        }
    }
    let mut query = db.prepare(
        "SELECT row_id,id,tag,embedding FROM memory_entries
         WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND (?4 IS NULL OR tag=?4)
         AND (?5 IS NULL OR agent_retention_until_ms IS NULL OR agent_retention_until_ms>?5)
         ORDER BY id LIMIT 1024",
    )?;
    let horizon = retention_horizon(&collection)?;
    let mut rows = query.query(params![
        scope.tenant,
        scope.partition,
        collection,
        tag,
        horizon
    ])?;
    let mut output = Vec::new();
    while let Some(row) = rows.next()? {
        let matched = lexical.contains(&row.get::<_, i64>(0)?);
        if !matched && embedding.is_none() {
            continue;
        }
        let similarity = if let Some(embedding) = &embedding {
            let bytes = row.get_ref(3)?.as_blob().map_err(rusqlite::Error::from)?;
            let vector = decode_embedding(bytes)?;
            if vector.len() != embedding.len() {
                return Err(Error::Layout("invalid memory embedding length".into()));
            }
            Some(score(&vector, embedding, distance))
        } else {
            None
        };
        output.push(MemoryHit {
            id: row.get(1)?,
            text: String::new(),
            tag: row.get(2)?,
            similarity,
            lexical_match: matched,
            rank: 0.0,
        });
    }
    rank(&mut output, embedding.is_some(), limit);
    let mut content = db.prepare(
        "SELECT text FROM memory_entries WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3 AND id=?4",
    )?;
    for hit in &mut output {
        hit.text = content.query_row(
            params![scope.tenant, scope.partition, collection, hit.id],
            |row| row.get(0),
        )?;
    }
    Ok(output)
}

pub(crate) fn rank(output: &mut Vec<MemoryHit>, vector: bool, limit: u32) {
    // Rank fusion keeps lexical relevance comparable across different distance ranges.
    output.sort_by(|a, b| {
        b.similarity
            .unwrap_or_default()
            .total_cmp(&a.similarity.unwrap_or_default())
            .then_with(|| a.id.cmp(&b.id))
    });
    for (index, hit) in output.iter_mut().enumerate() {
        hit.rank = if hit.lexical_match { 1.0 / 61.0 } else { 0.0 };
        if vector {
            hit.rank += 1.0 / (61.0 + index as f64);
        }
    }
    output.sort_by(|a, b| b.rank.total_cmp(&a.rank).then_with(|| a.id.cmp(&b.id)));
    output.truncate(limit as usize);
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn run(db: &Connection, scope: &Scope, request: MemoryRequest) -> Result<MemoryResult> {
    storage_collection_name(request.collection())?;
    let condition = request.write_condition();
    Ok(match request {
        MemoryRequest::Info { collection } => {
            let (count, dimensions): (u32, Option<u32>) = db.query_row(
                "SELECT count(*),max(length(embedding))/4 FROM memory_entries
                 WHERE tenant_id=?1 AND partition_id=?2 AND collection=?3
                 AND (?4 IS NULL OR agent_retention_until_ms IS NULL OR agent_retention_until_ms>?4)",
                params![scope.tenant, scope.partition, collection, retention_horizon(&collection)?],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            MemoryResult::Info {
                count,
                dimensions: dimensions.map(|d| d as usize),
            }
        }
        MemoryRequest::Get { collection, ids } => MemoryResult::Records {
            entries: get(db, scope, &collection, ids)?,
        },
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
        } => MemoryResult::Applied {
            affected: upsert(db, scope, &collection, entries, condition)?,
        },
        MemoryRequest::Delete { collection, ids } => MemoryResult::Applied {
            affected: delete(db, scope, &collection, ids)?,
        },
        request => MemoryResult::Matches {
            hits: search(db, scope, request)?,
        },
    })
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn index_scope(db: &Connection, scope: &Scope) -> Result<()> {
    let mut rows = db.prepare(
        "SELECT row_id,collection,text FROM memory_entries WHERE tenant_id=?1 AND partition_id=?2",
    )?;
    let mut rows = rows.query(params![scope.tenant, scope.partition])?;
    let mut insert = db.prepare("INSERT INTO memory_terms(rowid,scope,text) VALUES (?1,?2,?3)")?;
    while let Some(row) = rows.next()? {
        let collection: String = row.get(1)?;
        insert.execute(params![
            row.get::<_, i64>(0)?,
            scope_token(scope, &collection),
            row.get::<_, String>(2)?
        ])?;
    }
    Ok(())
}
