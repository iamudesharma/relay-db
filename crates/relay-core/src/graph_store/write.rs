//! Plan graph changes inside a single shard transaction.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

/// Bound derived graph keys, retained historical images, and counter payloads
/// before adding a prepared request to the native commit queue.
pub(crate) fn preparation_bytes(mutations: &[crate::Mutation]) -> usize {
    use crate::Mutation;
    mutations
        .iter()
        .map(|m| {
            let collection = match m {
                Mutation::Insert { collection, .. }
                | Mutation::Upsert { collection, .. }
                | Mutation::Update { collection, .. }
                | Mutation::CompareAndSwap { collection, .. }
                | Mutation::Delete { collection, .. } => collection,
            };
            if collection.starts_with(NODE) || collection.starts_with(EDGE) {
                128 * 1024
            } else if collection.starts_with(ALIAS) || collection.starts_with(MERGE) {
                // At most four compact participant indexes, two evictions and the new evidence image.
                32 * 1024
            } else {
                0
            }
        })
        .sum()
}

pub(super) fn read_staged(
    changes: &Changes,
    get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
    key: &[u8],
) -> Result<Option<Vec<u8>>> {
    match changes.get(key) {
        Some(v) => Ok(v.clone()),
        None => get(key),
    }
}
fn recording_time(
    scope: &Scope,
    writes: &mut Changes,
    get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
) -> Result<i64> {
    let clock_key = scoped(CLOCK, scope);
    // Every graph change in this logical commit uses the same recorded time.
    let now = match writes.get(&clock_key) {
        Some(staged) => decode_counter(staged.clone())?
            .ok_or_else(|| Error::Layout("missing staged graph clock".into()))?,
        None => {
            let wall_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| Error::Invalid("clock before Unix epoch"))?
                .as_millis();
            let last = decode_counter(get(&clock_key)?)?.unwrap_or(0);
            let next = last
                .checked_add(1)
                .ok_or(Error::VersionConflict)?
                .max(u64::try_from(wall_ms).map_err(|_| Error::VersionConflict)?);
            writes.insert(clock_key, Some(next.to_be_bytes().to_vec()));
            next
        }
    };
    i64::try_from(now).map_err(|_| Error::VersionConflict)
}

fn count_change(
    changes: &mut Changes,
    get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
    key: Vec<u8>,
    add: bool,
    node_counter: bool,
) -> Result<()> {
    let count = decode_counter(read_staged(changes, get, &key)?)?;
    if node_counter && count.is_none() {
        return Err(Error::Layout("missing graph node reference counter".into()));
    }
    let count = count.unwrap_or(0);
    let next = if add {
        count.checked_add(1)
    } else {
        count.checked_sub(1)
    }
    .ok_or_else(|| Error::Layout("invalid graph reference count".into()))?;
    changes.insert(
        key,
        (node_counter || next != 0).then(|| next.to_be_bytes().to_vec()),
    );
    Ok(())
}
fn adjust(changes: &mut Changes, before: Keys, after: Keys, id: &str) {
    for key in before.difference(&after) {
        changes.insert(key.clone(), None);
    }
    for key in after.difference(&before) {
        changes.insert(key.clone(), Some(id.as_bytes().to_vec()));
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Change<'a> {
    pub namespace: &'a str,
    pub id: &'a str,
    pub prior: Option<(i64, &'a Value)>,
    pub next: Option<&'a Value>,
}
pub(crate) fn stage(
    scope: &Scope,
    change: Change<'_>,
    writes: &mut Changes,
    get: impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
    exists: impl Fn(&str, &str) -> Result<bool>,
) -> Result<()> {
    crate::retrieval::journal::record(scope, change, writes, &get)?;
    let Change {
        namespace,
        id,
        prior,
        next,
    } = change;
    let Some((kind, collection)) = [NODE, EDGE, VECTOR, ALIAS, MERGE]
        .into_iter()
        .find_map(|kind| namespace.strip_prefix(kind).map(|c| (kind, c)))
    else {
        return Ok(());
    };
    let space = Space { scope, collection };
    let before = prior.map(|(_, v)| v);
    let dep = |kind: &str, id: &str| space.key(DEPENDENTS, &[kind, id]);
    if matches!(kind, ALIAS | MERGE) {
        let field = if kind == MERGE { "target" } else { "node_id" };
        for (body, adding) in [(before, false), (next, true)] {
            if let Some(body) = body {
                let target = body[field]
                    .as_str()
                    .ok_or(Error::Invalid("invalid entity reference"))?;
                if adding && !exists(NODE, target)? {
                    return Err(Error::NotFound);
                }
                if kind == MERGE {
                    if adding
                        && (!exists(NODE, id)?
                            || exists(MERGE, target)?
                            || decode_counter(read_staged(
                                writes,
                                &get,
                                &space.key(REDIRECTS_IN, &[id]),
                            )?)?
                            .unwrap_or(0)
                                != 0)
                    {
                        return Err(Error::Conflict);
                    }
                    count_change(
                        writes,
                        &get,
                        space.key(REDIRECTS_IN, &[target]),
                        adding,
                        false,
                    )?;
                    let mut member = space.key(REDIRECTS_IN, &[target, "members"]);
                    member.extend_from_slice(id.as_bytes());
                    writes.insert(member, adding.then(|| id.as_bytes().to_vec()));
                    count_change(writes, &get, dep(NODE, id), adding, true)?;
                }
                count_change(writes, &get, dep(NODE, target), adding, true)?;
            }
        }
        let now = recording_time(scope, writes, &get)?;
        audit::append(space, kind, &change, now, writes, &get)?;
        return Ok(());
    }
    // A node with a missing count cannot prove it has no retained dependents.
    if kind == NODE && next.is_none() {
        match decode_counter(read_staged(writes, &get, &dep(NODE, id))?)? {
            Some(0) => {
                audit::erase_subject(space, id, writes, &get)?;
                writes.insert(dep(NODE, id), None);
            }
            _ => return Err(Error::Conflict),
        }
    }
    if kind == NODE && before.is_none() && next.is_some() {
        writes.insert(dep(NODE, id), Some(0u64.to_be_bytes().to_vec()));
    }
    if kind == VECTOR {
        if next.is_none()
            && decode_counter(read_staged(writes, &get, &dep(VECTOR, id))?)?.unwrap_or(0) > 0
        {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    let meta_key = space.key(META, &[kind, id]);
    let metadata_bytes = read_staged(writes, &get, &meta_key)?;
    let old_edge = before.filter(|_| kind == EDGE).map(endpoints).transpose()?;
    let new_edge = next.filter(|_| kind == EDGE).map(endpoints).transpose()?;
    if kind == EDGE {
        if let Some(edge) = new_edge.as_ref()
            && (!exists(NODE, &edge.from)? || !exists(NODE, &edge.to)?)
        {
            return Err(Error::NotFound);
        }
        adjust(
            writes,
            old_edge
                .as_ref()
                .map(|e| space.edge_keys(id, e, false))
                .unwrap_or_default(),
            new_edge
                .as_ref()
                .map(|e| space.edge_keys(id, e, false))
                .unwrap_or_default(),
            id,
        );
    } else {
        let keys = |v: Option<&Value>| {
            v.map(|b| space.indexed_nodes(id, b))
                .transpose()
                .map(Option::unwrap_or_default)
        };
        // An existing phase-8.3 node's first write also installs its current indexes.
        let indexed = metadata_bytes.is_some();
        adjust(
            writes,
            if indexed { keys(before)? } else { Keys::new() },
            keys(next)?,
            id,
        );
    }

    let mut meta = metadata_bytes
        .map(|b| serde_json::from_slice(&b))
        .transpose()?
        .unwrap_or_else(Metadata::default);
    fn retained_vectors(meta: &Metadata) -> BTreeSet<String> {
        meta.history
            .iter()
            .filter_map(|h| h.vector.clone())
            .chain(meta.current_vector.clone())
            .collect()
    }
    let old_vectors = retained_vectors(&meta);
    let historic_keys = |meta: &Metadata, current: Option<&Endpoints>| {
        meta.history
            .iter()
            .filter_map(|h| h.endpoints.as_ref())
            .chain(current)
            .flat_map(|e| space.edge_keys(id, e, true))
            .collect::<Keys>()
    };
    let retained_endpoints = |meta: &Metadata, current: Option<&Endpoints>| {
        meta.history
            .iter()
            .filter_map(|h| h.endpoints.as_ref())
            .chain(current)
            .flat_map(|e| [e.from.clone(), e.to.clone()])
            .collect::<BTreeSet<_>>()
    };
    let old_nodes = retained_endpoints(&meta, old_edge.as_ref());
    let old_keys = historic_keys(&meta, old_edge.as_ref());
    if next.is_none() {
        for node in old_nodes {
            count_change(writes, &get, dep(NODE, &node), false, true)?;
        }
        for vector in old_vectors {
            count_change(writes, &get, dep(VECTOR, &vector), false, false)?;
        }
        for h in &meta.history {
            writes.insert(space.revision_key(kind, id, h.version), None);
        }
        writes.insert(meta_key, None);
        adjust(writes, old_keys, Keys::new(), id);
        return Ok(());
    }
    let now = recording_time(scope, writes, &get)?;
    // Intermediate mutations at the same commit timestamp cannot be observed.
    if let (Some((version, prior_body)), Some(from)) = (prior, meta.modified)
        && from != now
    {
        if meta.history.len() == MAX_HISTORY {
            let retired = meta.history.remove(0);
            meta.discarded_through = Some(retired.until);
            if kind == EDGE {
                let key = space.key(ADJACENCY_FRONTIER, &[]);
                let frontier = decode_counter(read_staged(writes, &get, &key)?)?
                    .unwrap_or(0)
                    .max(retired.until as u64);
                writes.insert(key, Some(frontier.to_be_bytes().to_vec()));
            }
            writes.insert(space.revision_key(kind, id, retired.version), None);
        }
        writes.insert(
            space.revision_key(kind, id, version),
            Some(serde_json::to_vec(prior_body)?),
        );
        meta.history.push(HistoricalVersion {
            version,
            from,
            until: now,
            endpoints: old_edge,
            vector: meta.current_vector.take(),
        });
    }
    meta.current_vector = next
        .and_then(|v| v["properties"]["embedding_id"].as_str())
        .map(str::to_owned);
    let new_nodes = retained_endpoints(&meta, new_edge.as_ref());
    for node in old_nodes.difference(&new_nodes) {
        count_change(writes, &get, dep(NODE, node), false, true)?;
    }
    for node in new_nodes.difference(&old_nodes) {
        count_change(writes, &get, dep(NODE, node), true, true)?;
    }
    let new_vectors = retained_vectors(&meta);
    for vector in old_vectors.difference(&new_vectors) {
        count_change(writes, &get, dep(VECTOR, vector), false, false)?;
    }
    for vector in new_vectors.difference(&old_vectors) {
        if !exists(VECTOR, vector)? {
            return Err(Error::NotFound);
        }
        count_change(writes, &get, dep(VECTOR, vector), true, false)?;
    }
    if before.is_none() {
        meta.created = Some(now);
    }
    meta.modified = Some(now);
    adjust(
        writes,
        old_keys,
        historic_keys(&meta, new_edge.as_ref()),
        id,
    );
    writes.insert(meta_key, Some(serde_json::to_vec(&meta)?));
    Ok(())
}

/// Upgrade the old graph namespace without replaying logical mutations or emitting events.
/// The caller visits all legacy nodes before edges and persists each marker with its indexes.
pub(crate) fn backfill(
    space: Space<'_>,
    kind: &str,
    id: &str,
    body: &Value,
    writes: &mut Changes,
    get: impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
    exists: impl Fn(&str, &str) -> Result<bool>,
) -> Result<()> {
    let meta_key = space.key(META, &[kind, id]);
    if read_staged(writes, &get, &meta_key)?.is_some() {
        return Ok(());
    }
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Invalid("clock before Unix epoch"))?
        .as_millis();
    let clock_key = scoped(CLOCK, space.scope);
    let since = u64::try_from(wall)
        .map_err(|_| Error::VersionConflict)?
        .max(decode_counter(read_staged(writes, &get, &clock_key)?)?.unwrap_or(0));
    writes.insert(clock_key, Some(since.to_be_bytes().to_vec()));
    if kind == NODE {
        writes.insert(
            space.key(DEPENDENTS, &[NODE, id]),
            Some(0u64.to_be_bytes().to_vec()),
        );
        adjust(writes, Keys::new(), space.indexed_nodes(id, body)?, id);
    } else {
        let edge = endpoints(body)?;
        for endpoint in BTreeSet::from([edge.from.as_str(), edge.to.as_str()]) {
            if !exists(NODE, endpoint)? {
                return Err(Error::Layout("dangling legacy graph edge".into()));
            }
            count_change(
                writes,
                &get,
                space.key(DEPENDENTS, &[NODE, endpoint]),
                true,
                true,
            )?;
        }
        adjust(writes, Keys::new(), space.edge_keys(id, &edge, false), id);
        adjust(writes, Keys::new(), space.edge_keys(id, &edge, true), id);
        writes.insert(
            space.key(ADJACENCY_FRONTIER, &[]),
            Some(since.to_be_bytes().to_vec()),
        );
    }
    let mut meta = Metadata {
        modified: Some(since.try_into().map_err(|_| Error::VersionConflict)?),
        ..Default::default()
    };
    // Legacy writers allowed a graph node to arrive before its embedding. Keep
    // that identity protected so a subsequently supplied vector cannot be deleted
    // while the referring image is current or retained.
    if let Some(vector) = body["properties"]["embedding_id"].as_str()
        && models::name(vector).is_ok()
    {
        count_change(
            writes,
            &get,
            space.key(DEPENDENTS, &[VECTOR, vector]),
            true,
            false,
        )?;
        meta.current_vector = Some(vector.to_owned());
    }
    writes.insert(meta_key, Some(serde_json::to_vec(&meta)?));
    Ok(())
}
