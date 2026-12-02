//! Identity changes share one evidence record across both participants.
//! Either subject's erasure, or eviction from either bounded index, removes it.
use super::write::read_staged;
use super::*;

const AUDIT: u8 = 0x4d;
const MAX_EVENTS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentityAuditAction {
    BindAlias,
    DeleteAlias,
    MergeEntity,
    UnmergeEntity,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityAuditEntry {
    pub audit_id: String,
    pub recorded_at_ms: i64,
    pub action: IdentityAuditAction,
    pub subject_id: String,
    pub target_id: Option<String>,
    pub namespace: Option<String>,
    pub identifier: Option<String>,
    /// Evidence supplied for the binding, including when that binding was removed.
    pub binding_evidence: String,
}

impl IdentityAuditEntry {
    fn subjects(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.subject_id.as_str()).chain(self.target_id.as_deref())
    }
    pub(crate) fn involves(&self, id: &str) -> bool {
        self.subjects().any(|node| node == id)
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct AuditReference {
    pub id: String,
    pub at: i64,
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct AuditIndex {
    pub refs: Vec<AuditReference>,
    pub first_evicted_ms: Option<i64>,
}

fn subject_key(space: Space<'_>, id: &str) -> Vec<u8> {
    space.key(AUDIT, &["subject", id])
}
fn record_key(space: Space<'_>, id: &str) -> Vec<u8> {
    space.key(AUDIT, &["entry", id])
}

fn decode_index(raw: Option<Vec<u8>>) -> Result<AuditIndex> {
    let Some(raw) = raw else {
        return Ok(AuditIndex::default());
    };
    let index: AuditIndex = serde_json::from_slice(&raw)?;
    if index.refs.len() > MAX_EVENTS
        || index
            .refs
            .iter()
            .any(|r| r.id.len() != 32 || !r.id.as_bytes().iter().all(u8::is_ascii_hexdigit))
    {
        return Err(Error::Layout("invalid identity audit index".into()));
    }
    Ok(index)
}

pub(super) fn read_index(
    store: &impl ReadStore,
    space: Space<'_>,
    id: &str,
    cutoff: Option<i64>,
) -> Result<AuditIndex> {
    let raw = store.key(&subject_key(space, id))?;
    if let (Some(read), Some(raw)) = (store.scratch(), &raw) {
        read.json(raw)?;
    }
    let mut index = decode_index(raw)?;
    if let Some(at) = cutoff {
        index.refs.retain(|r| r.at <= at);
        index.refs.shrink_to_fit();
        index.first_evicted_ms = index.first_evicted_ms.filter(|time| *time <= at);
    }
    Ok(index)
}

fn decode_entry(id: &str, raw: Option<Vec<u8>>) -> Result<IdentityAuditEntry> {
    let bytes = raw.ok_or_else(|| Error::Layout("missing indexed identity audit entry".into()))?;
    let e: IdentityAuditEntry = serde_json::from_slice(&bytes)?;
    if e.audit_id != id {
        return Err(Error::Layout(
            "identity audit key differs from record".into(),
        ));
    }
    Ok(e)
}

pub(super) fn read_entry(
    store: &impl ReadStore,
    space: Space<'_>,
    id: &str,
) -> Result<IdentityAuditEntry> {
    let raw = store.key(&record_key(space, id))?;
    if let (Some(read), Some(raw)) = (store.scratch(), &raw) {
        read.json(raw)?;
    }
    decode_entry(id, raw)
}

fn staged_index(
    space: Space<'_>,
    id: &str,
    writes: &Changes,
    get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
) -> Result<AuditIndex> {
    decode_index(read_staged(writes, get, &subject_key(space, id))?)
}
fn save_index(space: Space<'_>, id: &str, index: &AuditIndex, writes: &mut Changes) -> Result<()> {
    let value = if index.refs.is_empty() && index.first_evicted_ms.is_none() {
        None
    } else {
        Some(serde_json::to_vec(index)?)
    };
    writes.insert(subject_key(space, id), value);
    Ok(())
}

fn remove(
    space: Space<'_>,
    subject: &str,
    id: &str,
    evicted: bool,
    writes: &mut Changes,
    get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
) -> Result<()> {
    let key = record_key(space, id);
    let event = decode_entry(id, read_staged(writes, get, &key)?)?;
    if !event.involves(subject) {
        return Err(Error::Layout("identity audit participant mismatch".into()));
    }
    for node in event.subjects() {
        let mut index = staged_index(space, node, writes, get)?;
        let pos = index
            .refs
            .iter()
            .position(|r| r.id == id && r.at == event.recorded_at_ms)
            .ok_or_else(|| Error::Layout("missing identity audit participant index".into()))?;
        index.refs.remove(pos);
        if evicted {
            let first = index
                .first_evicted_ms
                .map_or(event.recorded_at_ms, |t| t.min(event.recorded_at_ms));
            index.first_evicted_ms = Some(first);
        }
        save_index(space, node, &index, writes)?;
    }
    writes.insert(key, None);
    Ok(())
}

pub(super) fn erase_subject(
    space: Space<'_>,
    subject: &str,
    writes: &mut Changes,
    get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
) -> Result<()> {
    let key = subject_key(space, subject);
    let Some(raw) = read_staged(writes, get, &key)? else {
        return Ok(());
    };
    for reference in decode_index(Some(raw))?.refs {
        remove(space, subject, &reference.id, false, writes, get)?;
    }
    writes.insert(key, None);
    Ok(())
}

pub(super) fn append(
    space: Space<'_>,
    kind: &str,
    change: &Change<'_>,
    recorded_at_ms: i64,
    writes: &mut Changes,
    get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
) -> Result<()> {
    let adding = change.next.is_some();
    let body = change
        .next
        .or_else(|| change.prior.map(|(_, body)| body))
        .ok_or(Error::VersionConflict)?;
    let field = |name: &str| {
        body[name]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::Layout("invalid identity audit source".into()))
    };
    let (action, subject_id, target_id, namespace, identifier) = if kind == MERGE {
        (
            if adding {
                IdentityAuditAction::MergeEntity
            } else {
                IdentityAuditAction::UnmergeEntity
            },
            change.id.to_owned(),
            Some(field("target")?),
            None,
            None,
        )
    } else {
        (
            if adding {
                IdentityAuditAction::BindAlias
            } else {
                IdentityAuditAction::DeleteAlias
            },
            field("node_id")?,
            None,
            Some(field("namespace")?),
            Some(field("identifier")?),
        )
    };
    let mut random = [0u8; 16];
    getrandom::fill(&mut random).map_err(|_| Error::Random)?;
    let event = IdentityAuditEntry {
        audit_id: hex::encode(random),
        recorded_at_ms,
        action,
        subject_id,
        target_id,
        namespace,
        identifier,
        binding_evidence: field("evidence")?,
    };
    let key = record_key(space, &event.audit_id);
    if read_staged(writes, get, &key)?.is_some() {
        return Err(Error::Random);
    }
    for subject in event.subjects() {
        let index = staged_index(space, subject, writes, get)?;
        if index.refs.len() == MAX_EVENTS {
            remove(space, subject, &index.refs[0].id, true, writes, get)?;
        }
    }
    for subject in event.subjects() {
        let mut index = staged_index(space, subject, writes, get)?;
        index.refs.push(AuditReference {
            id: event.audit_id.clone(),
            at: recorded_at_ms,
        });
        save_index(space, subject, &index, writes)?;
    }
    writes.insert(key, Some(serde_json::to_vec(&event)?));
    Ok(())
}
