#[cfg(feature = "sqlite-backend")]
use crate::{credentials::unix_seconds, storage::Scope, voice};
#[cfg(feature = "sqlite-backend")]
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Error, Result, SessionFence, VoiceTurn};

#[cfg(feature = "sqlite-backend")]
pub(crate) const MIGRATION: &str = "
ALTER TABLE voice_transitions ADD COLUMN played_ms INTEGER;
ALTER TABLE voice_sessions ADD COLUMN lease_token TEXT;
ALTER TABLE voice_sessions ADD COLUMN lease_expires_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE voice_turns ADD COLUMN alignment TEXT;
ALTER TABLE voice_turns ADD COLUMN played_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE voice_turns ADD COLUMN context_order INTEGER NOT NULL DEFAULT 0;
ALTER TABLE voice_turns ADD COLUMN conversation_id TEXT;
UPDATE voice_turns AS t SET conversation_id=(
    SELECT s.conversation_id FROM voice_sessions s
    WHERE s.tenant_id=t.tenant_id AND s.partition_id=t.partition_id AND s.session_id=t.session_id
);
CREATE INDEX voice_turn_context ON voice_turns
    (tenant_id,partition_id,conversation_id,context_order DESC,turn_epoch DESC,session_id,generation);
CREATE TABLE voice_context_versions (
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, version INTEGER NOT NULL,
    PRIMARY KEY(tenant_id,partition_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE voice_snapshots (
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, session_id TEXT NOT NULL,
    version INTEGER NOT NULL, body TEXT NOT NULL,
    PRIMARY KEY(tenant_id,partition_id,session_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE voice_memories (
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, conversation_id TEXT NOT NULL,
    id TEXT NOT NULL, text TEXT NOT NULL, embedding TEXT NOT NULL,
    PRIMARY KEY(tenant_id,partition_id,conversation_id,id)
) STRICT, WITHOUT ROWID;
CREATE TABLE voice_tool_calls (
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, session_id TEXT NOT NULL,
    id TEXT NOT NULL, tool TEXT NOT NULL, arguments TEXT NOT NULL, external_id TEXT NOT NULL,
    claim TEXT NOT NULL, success INTEGER, result TEXT,
    PRIMARY KEY(tenant_id,partition_id,session_id,id)
) STRICT, WITHOUT ROWID;";

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AlignmentPoint {
    pub end_ms: u32,
    pub text_end: usize,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct VoiceLease {
    pub token: String,
    pub fence: SessionFence,
    pub expires_at: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoicePlayback {
    pub original: VoiceTurn,
    pub heard_text: String,
    pub played_ms: u32,
    pub duration_ms: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoiceSnapshot {
    pub version: i64,
    pub value: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoiceContextTurn {
    pub fence: SessionFence,
    pub transcript: String,
    pub heard_text: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoiceMemory {
    pub id: String,
    pub text: String,
    pub score: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VoiceContext {
    pub version: i64,
    pub fence: SessionFence,
    pub turns: Vec<VoiceContextTurn>,
    pub memories: Vec<VoiceMemory>,
    pub included_text_bytes: usize,
    pub truncated: bool,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct ToolCall {
    pub external_id: String,
    pub claim: Option<String>,
    pub success: Option<bool>,
    pub result: Option<Value>,
}

/// Explicit system-authored transitions for a fenced database voice session.
#[cfg(feature = "workflow-event-triggers")]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VoiceLifecycleTransition {
    End,
    Expire,
    Cleanup,
}

#[cfg(feature = "workflow-event-triggers")]
impl VoiceLifecycleTransition {
    const ENDED: &str = "relaydb:voice:ended:v1";
    const EXPIRED: &str = "relaydb:voice:expired:v1";
    const ENDED_CLEAN: &str = "relaydb:voice:ended-clean:v1";
    const EXPIRED_CLEAN: &str = "relaydb:voice:expired-clean:v1";

    pub(crate) fn operation(self) -> &'static str {
        match self {
            Self::End => "voice_session_ended",
            Self::Expire => "voice_session_expired",
            Self::Cleanup => "voice_session_cleaned",
        }
    }

    // Terminal rows cannot hold a provider lease. Reserve these non-hex values
    // in the existing token field so backup and layout conversion retain the
    // transition receipt without a format change. An exact replay is a no-op.
    pub(crate) fn apply(
        self,
        marker: Option<&str>,
        expires_at: u64,
        now: u64,
    ) -> Result<Option<&'static str>> {
        if expires_at == 0 {
            return match (self, marker) {
                (Self::End, Some(Self::ENDED | Self::ENDED_CLEAN))
                | (Self::Expire, Some(Self::EXPIRED | Self::EXPIRED_CLEAN))
                | (Self::Cleanup, Some(Self::ENDED_CLEAN | Self::EXPIRED_CLEAN)) => Ok(None),
                (Self::Cleanup, Some(Self::ENDED)) => Ok(Some(Self::ENDED_CLEAN)),
                (Self::Cleanup, Some(Self::EXPIRED)) => Ok(Some(Self::EXPIRED_CLEAN)),
                _ => Err(Error::Conflict),
            };
        }
        match self {
            Self::End if expires_at > now => Ok(Some(Self::ENDED)),
            Self::Expire if expires_at <= now => Ok(Some(Self::EXPIRED)),
            _ => Err(Error::Conflict),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum VoiceAction {
    Acquire {
        fence: SessionFence,
        previous: Option<String>,
        ttl_seconds: u32,
    },
    Release {
        fence: SessionFence,
        lease: String,
    },
    PlaybackAck {
        fence: SessionFence,
        lease: Option<String>,
        played_ms: u32,
    },
    PlaybackRead {
        fence: SessionFence,
    },
    SnapshotPut {
        fence: SessionFence,
        lease: Option<String>,
        expected_version: Option<i64>,
        value: Value,
    },
    SnapshotRead {
        session_id: String,
    },
    MemoryDelete {
        fence: SessionFence,
        lease: Option<String>,
        id: String,
    },
    MemoryPut {
        fence: SessionFence,
        lease: Option<String>,
        id: String,
        text: String,
        embedding: Vec<f64>,
    },
    Context {
        session_id: String,
        query_embedding: Option<Vec<f64>>,
        budget_bytes: usize,
    },
    ToolBegin {
        fence: SessionFence,
        lease: Option<String>,
        id: String,
        tool: String,
        arguments: Value,
    },
    ToolFinish {
        session_id: String,
        id: String,
        claim: String,
        success: bool,
        result: Value,
    },
    ToolReconcile {
        fence: SessionFence,
        lease: String,
        id: String,
        external_id: String,
        success: bool,
        result: Value,
    },
    ToolRead {
        session_id: String,
        id: String,
    },
    #[cfg(feature = "workflow-event-triggers")]
    SessionLifecycle {
        fence: SessionFence,
        transition: VoiceLifecycleTransition,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum VoiceResult {
    Lease(VoiceLease),
    Playback(VoicePlayback),
    Snapshot(Option<VoiceSnapshot>),
    Context(VoiceContext),
    Tool(ToolCall),
    Applied,
    #[cfg(feature = "workflow-event-triggers")]
    Lifecycle {
        changed: bool,
    },
}

impl std::fmt::Debug for VoiceAction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("VoiceAction")
    }
}

impl VoiceAction {
    pub(crate) fn provider_fence(&self) -> Option<&SessionFence> {
        match self {
            Self::MemoryDelete { fence, .. }
            | Self::MemoryPut { fence, .. }
            | Self::SnapshotPut { fence, .. }
            | Self::ToolReconcile { fence, .. }
            | Self::ToolBegin { fence, .. } => Some(fence),
            _ => None,
        }
    }

    pub(crate) fn retained_bytes(&self) -> Result<usize> {
        let optional = |s: &Option<String>| s.as_ref().map_or(0, String::capacity);
        let json = |v: &Value| crate::native_resources::retained_json(v, 0);
        let owned = match self {
            Self::Acquire {
                fence, previous, ..
            } => fence.retained_bytes() + optional(previous),
            Self::Release { fence, lease } => fence.retained_bytes() + lease.capacity(),
            Self::PlaybackAck { fence, lease, .. } => fence.retained_bytes() + optional(lease),
            Self::PlaybackRead { fence } => fence.retained_bytes(),
            Self::SnapshotPut {
                fence,
                lease,
                value,
                ..
            } => fence.retained_bytes() + optional(lease) + json(value)?,
            Self::SnapshotRead { session_id } => session_id.capacity(),
            Self::MemoryDelete { fence, lease, id } => {
                fence.retained_bytes() + optional(lease) + id.capacity()
            }
            Self::MemoryPut {
                fence,
                lease,
                id,
                text,
                embedding,
            } => {
                fence.retained_bytes()
                    + optional(lease)
                    + id.capacity()
                    + text.capacity()
                    + embedding.capacity() * size_of::<f64>()
            }
            Self::Context {
                session_id,
                query_embedding,
                ..
            } => {
                session_id.capacity()
                    + query_embedding
                        .as_ref()
                        .map_or(0, |v| v.capacity() * size_of::<f64>())
            }
            Self::ToolBegin {
                fence,
                lease,
                id,
                tool,
                arguments,
            } => {
                fence.retained_bytes()
                    + optional(lease)
                    + id.capacity()
                    + tool.capacity()
                    + json(arguments)?
            }
            Self::ToolFinish {
                session_id,
                id,
                claim,
                result,
                ..
            } => session_id.capacity() + id.capacity() + claim.capacity() + json(result)?,
            Self::ToolReconcile {
                fence,
                lease,
                id,
                external_id,
                result,
                ..
            } => {
                fence.retained_bytes()
                    + lease.capacity()
                    + id.capacity()
                    + external_id.capacity()
                    + json(result)?
            }
            Self::ToolRead { session_id, id } => session_id.capacity() + id.capacity(),
            #[cfg(feature = "workflow-event-triggers")]
            Self::SessionLifecycle { fence, .. } => fence.retained_bytes(),
        };
        Ok(size_of::<Self>() + owned)
    }

    pub(crate) fn is_read(&self) -> bool {
        matches!(
            self,
            Self::PlaybackRead { .. }
                | Self::SnapshotRead { .. }
                | Self::Context { .. }
                | Self::ToolRead { .. }
        )
    }

    pub(crate) fn session_id(&self) -> &str {
        match self {
            #[cfg(feature = "workflow-event-triggers")]
            Self::SessionLifecycle { fence, .. } => &fence.session_id,
            Self::Acquire { fence, .. }
            | Self::Release { fence, .. }
            | Self::PlaybackAck { fence, .. }
            | Self::PlaybackRead { fence }
            | Self::SnapshotPut { fence, .. }
            | Self::MemoryDelete { fence, .. }
            | Self::MemoryPut { fence, .. }
            | Self::ToolBegin { fence, .. }
            | Self::ToolReconcile { fence, .. } => &fence.session_id,
            Self::SnapshotRead { session_id }
            | Self::Context { session_id, .. }
            | Self::ToolFinish { session_id, .. }
            | Self::ToolRead { session_id, .. } => session_id,
        }
    }
}

#[cfg(all(feature = "sqlite-backend", feature = "workflow-event-triggers"))]
pub(crate) fn apply_lifecycle(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
    transition: VoiceLifecycleTransition,
    expiry_grace: Option<u64>,
) -> Result<Option<String>> {
    let session =
        voice::stored_session(db, scope, &fence.session_id).map_err(voice::stale_if_missing)?;
    if session.fence != *fence {
        return Err(Error::StaleFence);
    }
    let (marker, lease_expires_at): (Option<String>, i64) = db.query_row(
        "SELECT lease_token,lease_expires_at FROM voice_sessions
         WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
        params![scope.tenant, scope.partition, fence.session_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let now = unix_seconds()?;
    if expiry_grace.is_some_and(|grace| {
        !crate::database::voice_expiry::due(session.expires_at, lease_expires_at as u64, now, grace)
    }) {
        return Ok(None);
    }
    let Some(marker) = transition.apply(marker.as_deref(), session.expires_at, now)? else {
        return Ok(None);
    };
    db.execute(
        "UPDATE voice_sessions SET expires_at=0,lease_token=?4,lease_expires_at=0
         WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
        params![scope.tenant, scope.partition, fence.session_id, marker],
    )?;
    if transition == VoiceLifecycleTransition::Cleanup {
        db.execute(
            "DELETE FROM voice_snapshots WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
            params![scope.tenant, scope.partition, fence.session_id],
        )?;
    }
    bump(db, scope)?;
    Ok(Some(session.conversation_id))
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn lease_check(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
    supplied: Option<&str>,
) -> Result<Option<u64>> {
    voice::verify(db, scope, fence)?;
    let (token, expiry): (Option<String>, i64) = db.query_row(
        "SELECT lease_token,lease_expires_at FROM voice_sessions
         WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
        params![scope.tenant, scope.partition, fence.session_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    match (token.as_deref(), supplied) {
        (None, None) => Ok(None),
        (Some(token), Some(supplied)) if token == supplied && expiry > unix_seconds()? as i64 => {
            Ok(Some(expiry as u64))
        }
        _ => Err(Error::VoiceLease),
    }
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn bump(db: &Connection, scope: &Scope) -> Result<i64> {
    Ok(db.query_row(
        "INSERT INTO voice_context_versions VALUES (?1,?2,1)
         ON CONFLICT(tenant_id,partition_id) DO UPDATE SET version=version+1 RETURNING version",
        params![scope.tenant, scope.partition],
        |r| r.get(0),
    )?)
}

pub(crate) fn validate_alignment(text: &str, alignment: &[AlignmentPoint]) -> Result<()> {
    if text.is_empty() || alignment.is_empty() || alignment.len() > 4096 {
        return Err(Error::Invalid(
            "playback needs nonempty text and at most 4096 alignment points",
        ));
    }
    let (mut ms, mut end) = (0, 0);
    for point in alignment {
        if point.end_ms <= ms
            || point.end_ms > 3_600_000
            || point.text_end <= end
            || !text.is_char_boundary(point.text_end)
        {
            return Err(Error::Invalid(
                "alignment must have increasing times and UTF-8 text boundaries",
            ));
        }
        (ms, end) = (point.end_ms, point.text_end);
    }
    if end != text.len() {
        return Err(Error::Invalid("alignment must cover all generated text"));
    }
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
fn random_id() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| Error::Random)?;
    Ok(hex::encode(bytes))
}

pub(crate) fn name(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 128 || value.contains('\0') {
        return Err(Error::Invalid(
            "identifiers must be 1–128 bytes without NUL",
        ));
    }
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
fn aligned(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
) -> Result<(VoiceTurn, Vec<AlignmentPoint>, u32)> {
    let (turn, alignment, played) = db.query_row(
        "SELECT transcript,generated,alignment,played_ms FROM voice_turns
         WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3 AND generation=?4 AND turn_epoch=?5",
        params![scope.tenant, scope.partition, fence.session_id, fence.generation, fence.turn_epoch],
        |r| Ok((VoiceTurn { transcript: r.get(0)?, generated: r.get(1)? }, r.get::<_, Option<String>>(2)?, r.get(3)?)),
    ).optional()?.ok_or(Error::NotFound)?;
    let alignment = alignment.ok_or(Error::Invalid("turn has no playback alignment"))?;
    Ok((turn, serde_json::from_str(&alignment)?, played))
}

pub(crate) fn playback(
    turn: VoiceTurn,
    alignment: &[AlignmentPoint],
    played_ms: u32,
) -> Result<VoicePlayback> {
    let duration_ms = alignment
        .last()
        .ok_or(Error::Invalid("empty alignment"))?
        .end_ms;
    let end = alignment
        .iter()
        .rev()
        .find(|point| point.end_ms <= played_ms)
        .map_or(0, |point| point.text_end);
    let heard_text = turn
        .generated
        .get(..end)
        .ok_or(Error::Invalid("invalid stored alignment"))?
        .to_owned();
    Ok(VoicePlayback {
        original: turn,
        heard_text,
        played_ms,
        duration_ms,
    })
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn validate_playback(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
    played_ms: u32,
) -> Result<()> {
    let (_, timeline, _) = aligned(db, scope, fence)?;
    if timeline.last().is_none_or(|point| played_ms > point.end_ms) {
        return Err(Error::Invalid("playback exceeds aligned duration"));
    }
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn confirm_playback(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
    played_ms: u32,
) -> Result<VoicePlayback> {
    let (turn, timeline, current) = aligned(db, scope, fence)?;
    let report = playback(turn, &timeline, current.max(played_ms))?;
    if played_ms > report.duration_ms {
        return Err(Error::Invalid("playback exceeds aligned duration"));
    }
    if played_ms > current {
        db.execute(
            "UPDATE voice_turns SET played_ms=?6 WHERE tenant_id=?1 AND partition_id=?2
             AND session_id=?3 AND generation=?4 AND turn_epoch=?5",
            params![
                scope.tenant,
                scope.partition,
                fence.session_id,
                fence.generation,
                fence.turn_epoch,
                played_ms
            ],
        )?;
        bump(db, scope)?;
    }
    Ok(report)
}

pub(crate) fn encode_value(mut value: Value) -> Result<String> {
    value.sort_all_objects();
    let encoded = serde_json::to_string(&value)?;
    if encoded.len() > 16 * 1024 {
        return Err(Error::Invalid("voice JSON exceeds 16 KiB"));
    }
    Ok(encoded)
}

#[cfg(feature = "sqlite-backend")]
fn snapshot(db: &Connection, scope: &Scope, id: &str) -> Result<Option<VoiceSnapshot>> {
    let row = db.query_row(
        "SELECT version,body FROM voice_snapshots WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
        params![scope.tenant, scope.partition, id], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)),
    ).optional()?;
    row.map(|(version, body)| {
        Ok(VoiceSnapshot {
            version,
            value: serde_json::from_str(&body)?,
        })
    })
    .transpose()
}

#[cfg(feature = "sqlite-backend")]
struct StoredTool {
    tool: String,
    args: String,
    external_id: String,
    claim: String,
    success: Option<bool>,
    result: Option<String>,
}

#[cfg(feature = "sqlite-backend")]
impl StoredTool {
    fn public(self, claimed: bool) -> Result<ToolCall> {
        Ok(ToolCall {
            external_id: self.external_id,
            claim: claimed.then_some(self.claim),
            success: self.success,
            result: self
                .result
                .map(|result| serde_json::from_str(&result))
                .transpose()?,
        })
    }
}

#[cfg(feature = "sqlite-backend")]
fn tool_call(
    db: &Connection,
    scope: &Scope,
    session: &str,
    id: &str,
) -> Result<Option<StoredTool>> {
    name(id)?;
    Ok(db
        .query_row(
            "SELECT tool,arguments,external_id,claim,success,result FROM voice_tool_calls
         WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3 AND id=?4",
            params![scope.tenant, scope.partition, session, id],
            |r| {
                Ok(StoredTool {
                    tool: r.get(0)?,
                    args: r.get(1)?,
                    external_id: r.get(2)?,
                    claim: r.get(3)?,
                    success: r.get(4)?,
                    result: r.get(5)?,
                })
            },
        )
        .optional()?)
}

#[cfg(feature = "sqlite-backend")]
fn finalize_tool(
    db: &Connection,
    scope: &Scope,
    session: &str,
    id: &str,
    mut call: StoredTool,
    success: bool,
    result: Value,
) -> Result<VoiceResult> {
    let encoded = encode_value(result)?;
    if call.success.is_some() {
        if call.success != Some(success) || call.result.as_ref() != Some(&encoded) {
            return Err(Error::IdempotencyConflict);
        }
    } else {
        db.execute(
            "UPDATE voice_tool_calls SET success=?5,result=?6
             WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3 AND id=?4",
            params![scope.tenant, scope.partition, session, id, success, encoded],
        )?;
        call.success = Some(success);
        call.result = Some(encoded);
    }
    Ok(VoiceResult::Tool(call.public(false)?))
}

pub(crate) fn unit(mut vector: Vec<f64>) -> Result<Vec<f64>> {
    if vector.is_empty() || vector.len() > 256 || vector.iter().any(|n| !n.is_finite()) {
        return Err(Error::Invalid("embeddings need 1 to 256 finite components"));
    }
    let scale = vector.iter().map(|n| n.abs()).fold(0.0, f64::max);
    if scale == 0.0 {
        return Err(Error::Invalid("embedding cannot be zero"));
    }
    let norm = vector
        .iter()
        .map(|n| (n / scale).powi(2))
        .sum::<f64>()
        .sqrt();
    for n in &mut vector {
        *n = (*n / scale) / norm;
    }
    Ok(vector)
}

#[cfg(feature = "sqlite-backend")]
fn context(
    db: &Connection,
    scope: &Scope,
    session_id: &str,
    query: Option<Vec<f64>>,
    budget: usize,
) -> Result<VoiceContext> {
    if !(1..=65_536).contains(&budget) {
        return Err(Error::Invalid(
            "context budget must be 1 to 65536 text bytes",
        ));
    }
    let session = voice::session(db, scope, session_id)?;
    let version = db
        .query_row(
            "SELECT version FROM voice_context_versions WHERE tenant_id=?1 AND partition_id=?2",
            params![scope.tenant, scope.partition],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let mut recent = db.prepare(
        "SELECT t.session_id,t.generation,t.turn_epoch,t.transcript,t.generated,t.alignment,t.played_ms
         FROM voice_turns t
         WHERE t.tenant_id=?1 AND t.partition_id=?2 AND t.conversation_id=?3
         ORDER BY t.context_order DESC,t.turn_epoch DESC,t.session_id,t.generation LIMIT 33",
    )?;
    let mut remaining = budget;
    let mut turns = Vec::new();
    let mut truncated = false;
    let mut rows = recent.query(params![
        scope.tenant,
        scope.partition,
        session.conversation_id
    ])?;
    while let Some(row) = rows.next()? {
        if turns.len() == 32 {
            truncated = true;
            break;
        }
        let fence = SessionFence {
            session_id: row.get(0)?,
            generation: row.get(1)?,
            turn_epoch: row.get(2)?,
        };
        let transcript: String = row.get(3)?;
        let generated: String = row.get(4)?;
        let heard_text = if let Some(alignment) = row.get::<_, Option<String>>(5)? {
            playback(
                VoiceTurn {
                    transcript: String::new(),
                    generated,
                },
                &serde_json::from_str::<Vec<AlignmentPoint>>(&alignment)?,
                row.get(6)?,
            )?
            .heard_text
        } else {
            generated
        };
        let needed = transcript.len() + heard_text.len();
        if needed > remaining {
            truncated = true;
            break;
        }
        remaining -= needed;
        turns.push(VoiceContextTurn {
            fence,
            transcript,
            heard_text,
        });
    }
    turns.reverse();

    let mut memories = Vec::new();
    if let Some(query) = query {
        let query = unit(query)?;
        let mut candidates = db.prepare(
            "SELECT id,text,embedding FROM voice_memories WHERE tenant_id=?1 AND partition_id=?2
             AND conversation_id=?3 ORDER BY id LIMIT 128",
        )?;
        let mut rows = candidates.query(params![
            scope.tenant,
            scope.partition,
            session.conversation_id
        ])?;
        let mut ranked = Vec::new();
        while let Some(row) = rows.next()? {
            let embedding: Vec<f64> = serde_json::from_str(&row.get::<_, String>(2)?)?;
            if embedding.len() != query.len() {
                continue;
            }
            let score = embedding
                .iter()
                .zip(&query)
                .map(|(left, right)| left * right)
                .sum();
            ranked.push(VoiceMemory {
                id: row.get(0)?,
                text: row.get(1)?,
                score,
            });
        }
        ranked.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
        for memory in ranked {
            if memories.len() == 8 || memory.text.len() > remaining {
                truncated = true;
                break;
            }
            remaining -= memory.text.len();
            memories.push(memory);
        }
    }
    Ok(VoiceContext {
        version,
        fence: session.fence,
        turns,
        memories,
        included_text_bytes: budget - remaining,
        truncated,
    })
}

/// Returns the old fence to cancel after committing a lease takeover/release.
#[cfg(feature = "sqlite-backend")]
pub(crate) fn run(
    db: &Connection,
    scope: &Scope,
    action: VoiceAction,
) -> Result<(VoiceResult, Option<SessionFence>)> {
    name(action.session_id())?;
    let mut cancel = None;
    let result = match action {
        #[cfg(feature = "workflow-event-triggers")]
        VoiceAction::SessionLifecycle { .. } => {
            return Err(Error::Invalid(
                "voice lifecycle requires the durable outbox",
            ));
        }
        VoiceAction::Acquire {
            mut fence,
            previous,
            ttl_seconds,
        } => {
            if !(5..=60).contains(&ttl_seconds) {
                return Err(Error::Invalid("lease TTL must be 5 to 60 seconds"));
            }
            let session =
                voice::session(db, scope, &fence.session_id).map_err(voice::stale_if_missing)?;
            if session.fence != fence {
                return Err(Error::StaleFence);
            }
            let now = unix_seconds()?;
            let (current, expiry): (Option<String>, i64) = db.query_row(
                "SELECT lease_token,lease_expires_at FROM voice_sessions WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
                params![scope.tenant, scope.partition, fence.session_id], |r| Ok((r.get(0)?,r.get(1)?)),
            )?;
            let token = if expiry > now as i64 {
                current
                    .filter(|token| previous.as_ref() == Some(token))
                    .ok_or(Error::VoiceLease)?
            } else {
                if previous.is_some() {
                    return Err(Error::VoiceLease);
                }
                cancel = Some(fence.clone());
                fence.turn_epoch = fence.turn_epoch.checked_add(1).ok_or(Error::StaleFence)?;
                random_id()?
            };
            let expires_at = session.expires_at.min(now + u64::from(ttl_seconds));
            db.execute(
                "UPDATE voice_sessions SET lease_token=?4,lease_expires_at=?5,turn_epoch=?6
                 WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
                params![
                    scope.tenant,
                    scope.partition,
                    fence.session_id,
                    token,
                    expires_at as i64,
                    fence.turn_epoch
                ],
            )?;
            if cancel.is_some() {
                bump(db, scope)?;
            }
            VoiceResult::Lease(VoiceLease {
                token,
                fence,
                expires_at,
            })
        }
        VoiceAction::Release { fence, lease } => {
            lease_check(db, scope, &fence, Some(&lease))?;
            db.execute(
                "UPDATE voice_sessions SET lease_expires_at=0 WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
                params![scope.tenant, scope.partition, fence.session_id],
            )?;
            cancel = Some(fence);
            VoiceResult::Applied
        }
        VoiceAction::PlaybackRead { fence } => {
            let (turn, timeline, played) = aligned(db, scope, &fence)?;
            VoiceResult::Playback(playback(turn, &timeline, played)?)
        }
        VoiceAction::PlaybackAck {
            fence,
            lease,
            played_ms,
        } => {
            lease_check(db, scope, &fence, lease.as_deref())?;
            VoiceResult::Playback(confirm_playback(db, scope, &fence, played_ms)?)
        }
        VoiceAction::SnapshotRead { session_id } => {
            VoiceResult::Snapshot(snapshot(db, scope, &session_id)?)
        }
        VoiceAction::SnapshotPut {
            fence,
            lease,
            expected_version,
            value,
        } => {
            lease_check(db, scope, &fence, lease.as_deref())?;
            let current = snapshot(db, scope, &fence.session_id)?.map_or(0, |data| data.version);
            if expected_version.is_some_and(|version| version != current) {
                return Err(Error::VersionConflict);
            }
            let version = current.checked_add(1).ok_or(Error::VersionConflict)?;
            let encoded = encode_value(value)?;
            db.execute(
                "INSERT INTO voice_snapshots VALUES (?1,?2,?3,?4,?5)
                 ON CONFLICT(tenant_id,partition_id,session_id) DO UPDATE SET version=excluded.version,body=excluded.body",
                params![scope.tenant, scope.partition, fence.session_id, version, encoded],
            )?;
            VoiceResult::Snapshot(Some(VoiceSnapshot {
                version,
                value: serde_json::from_str(&encoded)?,
            }))
        }
        VoiceAction::MemoryDelete { fence, lease, id } => {
            lease_check(db, scope, &fence, lease.as_deref())?;
            name(&id)?;
            let conversation = voice::session(db, scope, &fence.session_id)?.conversation_id;
            let changed = db.execute(
                "DELETE FROM voice_memories WHERE tenant_id=?1 AND partition_id=?2 AND conversation_id=?3 AND id=?4",
                params![scope.tenant,scope.partition,conversation,id],
            )?;
            if changed > 0 {
                bump(db, scope)?;
            }
            VoiceResult::Applied
        }
        VoiceAction::MemoryPut {
            fence,
            lease,
            id,
            text,
            embedding,
        } => {
            lease_check(db, scope, &fence, lease.as_deref())?;
            name(&id)?;
            if text.is_empty() || text.len() > 4096 {
                return Err(Error::Invalid("memory text must contain 1 to 4096 bytes"));
            }
            let conversation = voice::session(db, scope, &fence.session_id)?.conversation_id;
            let (count, existing): (u32, bool) = db.query_row(
                "SELECT count(*),coalesce(max(id=?4),0) FROM voice_memories
                 WHERE tenant_id=?1 AND partition_id=?2 AND conversation_id=?3",
                params![scope.tenant, scope.partition, conversation, id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if count >= 128 && !existing {
                return Err(Error::Overloaded);
            }
            db.execute(
                "INSERT INTO voice_memories VALUES (?1,?2,?3,?4,?5,?6)
                 ON CONFLICT(tenant_id,partition_id,conversation_id,id)
                 DO UPDATE SET text=excluded.text,embedding=excluded.embedding",
                params![
                    scope.tenant,
                    scope.partition,
                    conversation,
                    id,
                    text,
                    serde_json::to_string(&unit(embedding)?)?
                ],
            )?;
            bump(db, scope)?;
            VoiceResult::Applied
        }
        VoiceAction::Context {
            session_id,
            query_embedding,
            budget_bytes,
        } => VoiceResult::Context(context(
            db,
            scope,
            &session_id,
            query_embedding,
            budget_bytes,
        )?),
        VoiceAction::ToolBegin {
            fence,
            lease,
            id,
            tool,
            arguments,
        } => {
            lease_check(db, scope, &fence, lease.as_deref())?;
            name(&tool)?;
            let args = encode_value(arguments)?;
            let call = match tool_call(db, scope, &fence.session_id, &id)? {
                Some(call) if call.tool == tool && call.args == args => call.public(false)?,
                Some(_) => return Err(Error::IdempotencyConflict),
                None => {
                    let external_id = random_id()?;
                    let claim = random_id()?;
                    db.execute(
                        "INSERT INTO voice_tool_calls VALUES (?1,?2,?3,?4,?5,?6,?7,?8,NULL,NULL)",
                        params![
                            scope.tenant,
                            scope.partition,
                            fence.session_id,
                            id,
                            tool,
                            args,
                            external_id,
                            claim
                        ],
                    )?;
                    ToolCall {
                        external_id,
                        claim: Some(claim),
                        success: None,
                        result: None,
                    }
                }
            };
            VoiceResult::Tool(call)
        }
        VoiceAction::ToolFinish {
            session_id,
            id,
            claim,
            success,
            result,
        } => {
            let call = tool_call(db, scope, &session_id, &id)?.ok_or(Error::NotFound)?;
            if call.claim != claim {
                return Err(Error::Forbidden);
            }
            finalize_tool(db, scope, &session_id, &id, call, success, result)?
        }
        VoiceAction::ToolReconcile {
            fence,
            lease,
            id,
            external_id,
            success,
            result,
        } => {
            lease_check(db, scope, &fence, Some(&lease))?;
            let call = tool_call(db, scope, &fence.session_id, &id)?.ok_or(Error::NotFound)?;
            if call.external_id != external_id {
                return Err(Error::Forbidden);
            }
            finalize_tool(db, scope, &fence.session_id, &id, call, success, result)?
        }
        VoiceAction::ToolRead { session_id, id } => VoiceResult::Tool(
            tool_call(db, scope, &session_id, &id)?
                .ok_or(Error::NotFound)?
                .public(false)?,
        ),
    };
    Ok((result, cancel))
}
