//! A bounded collection-local invalidation log. The index can always be rebuilt
//! from authoritative rows when it falls behind the oldest retained generation.
use super::*;
use crate::{
    graph_store::{Change, Changes, Space},
    native_adapter::models::{EDGE, NODE, VECTOR},
};
pub(super) const STATE: u8 = 0x4e;
pub(super) const JOURNAL: u8 = 0x4f;
pub(super) const TIMES: u8 = 0x50;
pub(super) const HISTORY: i64 = 128;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Stamp {
    pub epoch: String,
    pub head: i64,
    pub definition: SearchDefinition,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Dirty {
    pub id: String,
    pub vector: bool,
    pub row: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_presence: Option<(bool, bool)>,
}

pub(super) fn document_fields(body: &Value) -> Result<(Option<i64>, Option<i64>)> {
    if let Some(evidence) = body["evidence"].as_str() {
        crate::graph_store::evidence(evidence)?;
    }
    if let Some(reference) = body.get("embedding_id").filter(|value| !value.is_null()) {
        crate::native_adapter::models::name(
            reference
                .as_str()
                .ok_or(Error::Invalid("embedding_id must be a string"))?,
        )?;
    }
    super::validity(body)
}

pub(crate) fn record(
    scope: &crate::storage::Scope,
    c: Change<'_>,
    writes: &mut Changes,
    get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
) -> Result<()> {
    let collection = crate::native_adapter::models::public_collection(c.namespace);
    let kind = &c.namespace[..c.namespace.len() - collection.len()];
    if !matches!(
        kind,
        "" | NODE
            | VECTOR
            | EDGE
            | DEFINITION
            | crate::graph_store::ALIAS
            | crate::graph_store::MERGE
    ) {
        return Ok(());
    }
    if kind != DEFINITION && writes.unindexed.contains(collection) {
        return Ok(());
    }
    let space = Space { scope, collection };
    let key = space.key(STATE, &[]);
    let read = |key: &[u8]| match writes.get(key) {
        Some(v) => Ok(v.clone()),
        None => get(key),
    };
    if kind == DEFINITION {
        let definition: SearchDefinition = serde_json::from_value(
            c.next
                .ok_or(Error::Invalid("index definition required"))?
                .clone(),
        )?;
        definition.validate()?;
        let mut seed = [0u8; 16];
        getrandom::fill(&mut seed).map_err(|_| Error::Invalid("system randomness unavailable"))?;
        let state = Stamp {
            epoch: hex::encode(seed),
            head: 0,
            definition,
        };
        writes.unindexed.remove(collection);
        writes.insert(key, Some(serde_json::to_vec(&state)?));
        return Ok(());
    }
    let Some(raw) = read(&key)? else {
        writes.unindexed.insert(collection.to_owned());
        return Ok(());
    };
    let mut stamp: Stamp = serde_json::from_slice(&raw)?;
    if kind.is_empty()
        && matches!(stamp.definition.source, SearchSource::Documents)
        && let Some(body) = c.next
    {
        document_fields(body)?;
    }
    if kind == VECTOR {
        if let Some(body) = c.next {
            let meta = &body["metadata"];
            if let Some(evidence) = meta.get("evidence").and_then(Value::as_str) {
                crate::graph_store::evidence(evidence)?;
            }
            if meta["model"].as_str() != Some(&stamp.definition.model)
                || meta["model_version"].as_str() != Some(&stamp.definition.model_version)
                || body["f32le"].as_str().map(str::len) != Some(8 * stamp.definition.dimensions)
            {
                return Err(Error::Invalid(
                    "vector does not match the configured embedding space",
                ));
            }
        }
        let tkey = space.key(TIMES, &[c.id]);
        if c.next.is_some() {
            let prior: Option<(Option<i64>, i64)> = read(&tkey)?
                .map(|v| serde_json::from_slice(&v))
                .transpose()?;
            let wall = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| Error::Invalid("clock before Unix epoch"))?
                .as_millis() as i64;
            let modified = prior.map_or(wall, |p| wall.max(p.1.saturating_add(1)));
            let created = prior.map_or_else(|| c.prior.is_none().then_some(modified), |p| p.0);
            writes.insert(tkey, Some(serde_json::to_vec(&(created, modified))?));
        } else {
            writes.insert(tkey, None);
        }
    }
    stamp.head = stamp.head.checked_add(1).ok_or(Error::VersionConflict)?;
    let jkey = space.key(JOURNAL, &[&(stamp.head % HISTORY).to_string()]);
    writes.insert(
        jkey,
        Some(serde_json::to_vec(&Dirty {
            id: c.id.to_owned(),
            vector: kind == VECTOR,
            vector_presence: (kind == VECTOR && stamp.definition.vector_storage.is_ivf())
                .then_some((c.prior.is_some(), c.next.is_some())),
            row: matches!(
                (&stamp.definition.source, kind),
                (SearchSource::Nodes, NODE)
                    | (SearchSource::Documents, "")
                    | (SearchSource::Vectors, VECTOR)
            ),
        })?),
    );
    writes.insert(key, Some(serde_json::to_vec(&stamp)?));
    Ok(())
}
