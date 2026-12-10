//! Durable voice rows below the existing runtime's authentication and cancellation gates.
#[cfg(feature = "sqlite-backend")]
pub(super) mod transfer;
use super::*;
use crate::{
    ToolCall, VoiceContext, VoiceContextTurn, VoiceLease, VoiceMemory, VoicePlayback,
    VoiceSnapshot, voice::stale_if_missing, voice_runtime as runtime,
};
use relay_storage_native::{MemoryReservation, Snapshot};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;

const SESSION: u8 = 0x30;
const VERSION: u8 = 0x31;
const ACTIVE: u8 = 0x32;
const TRANSITION: u8 = 0x33;
const TURN: u8 = 0x34;
const HISTORY: u8 = 0x35;
const MEMORY: u8 = 0x36;
const MEMORY_COUNT: u8 = 0x37;
const SNAPSHOT: u8 = 0x38;
const TOOL: u8 = 0x39;
pub(super) const VOICE_SCRATCH: usize = 512 * 1024;

#[derive(Serialize, Deserialize)]
struct StoredSession {
    session: VoiceSession,
    token: Option<String>,
    lease_expires: u64,
}

#[derive(Serialize, Deserialize)]
struct StoredTool {
    tool: String,
    arguments: Box<RawValue>,
    external_id: String,
    claim: String,
    outcome: Option<(bool, Box<RawValue>)>,
}

impl StoredTool {
    fn result(&self, claimed: bool) -> Result<VoiceResult> {
        Ok(VoiceResult::Tool(ToolCall {
            external_id: self.external_id.clone(),
            claim: claimed.then(|| self.claim.clone()),
            success: self.outcome.as_ref().map(|(ok, _)| *ok),
            result: self
                .outcome
                .as_ref()
                .map(|(_, value)| serde_json::from_str(value.get()))
                .transpose()?,
        }))
    }
}

pub(super) fn key(tag: u8, scope: &Scope, parts: &[&str]) -> Vec<u8> {
    let mut key = scoped(tag, scope);
    for part in parts {
        push_text(&mut key, part);
    }
    key
}

fn turn_key(scope: &Scope, fence: &SessionFence, field: u8) -> Vec<u8> {
    let mut k = key(TURN, scope, &[&fence.session_id, &fence.generation]);
    k.extend_from_slice(&fence.turn_epoch.to_be_bytes());
    k.push(field);
    k
}

pub(super) struct View<'a> {
    shard: &'a NativeShard,
    pub(super) scope: &'a Scope,
    pub(super) snapshot: Snapshot,
    pub(super) batch: WriteBatch,
    scratch: std::cell::RefCell<Option<MemoryReservation>>,
}

impl<'a> View<'a> {
    pub(super) fn new(shard: &'a NativeShard, scope: &'a Scope, bytes: usize) -> Result<Self> {
        let scratch = shard
            .engine
            .reserve_memory_class(MemoryClass::VoiceWork, bytes)
            .map_err(map_native)?;
        Ok(Self {
            shard,
            scope,
            snapshot: shard.engine.snapshot(),
            batch: WriteBatch::new(),
            scratch: std::cell::RefCell::new(scratch),
        })
    }
    pub(super) fn get<T: DeserializeOwned>(&self, k: &[u8]) -> Result<Option<T>> {
        self.snapshot
            .get(k)
            .map_err(map_native)?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()
            .map_err(Into::into)
    }
    // User JSON may decode to many allocated objects even in a small wire payload.
    // Retain both the decoded row and room for a public snapshot/tool clone.
    fn get_json<T: DeserializeOwned>(&self, k: &[u8]) -> Result<Option<T>> {
        let Some(bytes) = self.snapshot.get(k).map_err(map_native)? else {
            return Ok(None);
        };
        let estimate = crate::native_resources::decoded_json(&bytes).saturating_mul(2);
        if let Some(charge) = self.scratch.borrow_mut().as_mut() {
            charge.grow(estimate).map_err(map_native)?;
        }
        Ok(Some(serde_json::from_slice(&bytes)?))
    }
    pub(super) fn put<T: Serialize>(&mut self, k: Vec<u8>, value: &T) -> Result<()> {
        self.batch.put(k, serde_json::to_vec(value)?);
        Ok(())
    }
    pub(super) fn reply<T>(&self, value: T) -> ReadReply<T> {
        let mut charge = self.scratch.take();
        if let Some(charge) = &mut charge {
            charge.reclassify(MemoryClass::Response);
        }
        ReadReply { value, charge }
    }
    pub(super) fn commit(self, priority: Priority) -> Result<()> {
        if !self.batch.is_empty() {
            self.shard
                .engine
                .commit(
                    self.batch,
                    CommitOptions::new(priority, self.scope.tenant.clone()),
                )
                .map_err(map_native)?;
        }
        Ok(())
    }
    fn version(&self) -> Result<i64> {
        Ok(self.get(&key(VERSION, self.scope, &[]))?.unwrap_or(0))
    }
    fn bump(&mut self) -> Result<i64> {
        let version = self
            .version()?
            .checked_add(1)
            .ok_or(Error::VersionConflict)?;
        self.put(key(VERSION, self.scope, &[]), &version)?;
        Ok(version)
    }
    fn active(&self, id: &str) -> Result<StoredSession> {
        let now = unix_seconds()?;
        self.get::<StoredSession>(&key(SESSION, self.scope, &[id]))?
            .filter(|s| s.session.expires_at > now)
            .ok_or(Error::NotFound)
    }
    fn fenced(&self, fence: &SessionFence) -> Result<StoredSession> {
        let row = self.active(&fence.session_id).map_err(stale_if_missing)?;
        if row.session.fence != *fence {
            return Err(Error::StaleFence);
        }
        Ok(row)
    }
    pub(super) fn lease(&self, fence: &SessionFence, token: Option<&str>) -> Result<Option<u64>> {
        let row = self.fenced(fence)?;
        match (row.token.as_deref(), token) {
            (None, None) => Ok(None),
            (Some(owner), Some(token)) if owner == token && row.lease_expires > unix_seconds()? => {
                Ok(Some(row.lease_expires))
            }
            _ => Err(Error::VoiceLease),
        }
    }
    pub(super) fn session(&self, id: &str) -> Result<VoiceSession> {
        Ok(self.active(id)?.session)
    }

    #[cfg(feature = "workflow-event-triggers")]
    pub(super) fn expiry_scan(
        &self,
        after: &str,
        grace_seconds: u64,
    ) -> Result<crate::database::voice_expiry::ExpiryScan> {
        use crate::database::voice_expiry::{ExpiryEntry, ExpiryScan, SCAN_ROWS};

        let now = unix_seconds()?;
        let prefix = key(SESSION, self.scope, &[]);
        let mut start = prefix.clone();
        if !after.is_empty() {
            push_text(&mut start, after);
            start.push(0);
        }
        let (rows, _charge) = self
            .snapshot
            .range_charged(Some(&start), prefix_end(&prefix).as_deref(), SCAN_ROWS)
            .map_err(map_native)?;
        let rows = rows.into_iter().map(|(key_bytes, value)| {
            let stored: StoredSession = serde_json::from_slice(&value)?;
            let fence = stored.session.fence;
            if key(SESSION, self.scope, &[&fence.session_id]) != key_bytes {
                return Err(Error::Layout("invalid native voice session key".into()));
            }
            Ok(ExpiryEntry {
                fence,
                expires_at: stored.session.expires_at,
                lease_expires_at: stored.lease_expires,
            })
        });
        ExpiryScan::collect(rows, now, grace_seconds)
    }
    pub(super) fn open(mut self, id: &str, conversation: &str, ttl: u64) -> Result<VoiceSession> {
        let now = unix_seconds()?;
        let k = key(SESSION, self.scope, &[id]);
        let saved = self.get::<StoredSession>(&k)?;
        if saved
            .as_ref()
            .is_some_and(|s| s.session.conversation_id != conversation)
        {
            return Err(Error::Conflict);
        }
        let session = if let Some(row) = saved.filter(|s| s.session.expires_at > now) {
            row.session
        } else {
            let active_key = key(ACTIVE, self.scope, &[]);
            let mut expiries = self.get::<Vec<u64>>(&active_key)?.unwrap_or_default();
            expiries.retain(|expiry| *expiry > now);
            if expiries.len() >= 256 {
                return Err(Error::Overloaded);
            }
            let session = VoiceSession {
                fence: SessionFence {
                    session_id: id.to_owned(),
                    generation: random_hex()?,
                    turn_epoch: 0,
                },
                conversation_id: conversation.to_owned(),
                expires_at: now + ttl,
            };
            expiries.push(session.expires_at);
            self.put(active_key, &expiries)?;
            self.put(
                k,
                &StoredSession {
                    session: session.clone(),
                    token: None,
                    lease_expires: 0,
                },
            )?;
            session
        };
        self.bump()?;
        self.commit(Priority::Voice)?;
        Ok(session)
    }
    fn transition(
        &self,
        fence: &SessionFence,
        request: &str,
        interrupted: bool,
        played: Option<u32>,
    ) -> Result<Option<SessionFence>> {
        let current = self
            .active(&fence.session_id)
            .map_err(stale_if_missing)?
            .session
            .fence;
        if current.generation != fence.generation {
            return Err(Error::StaleFence);
        }
        let k = key(
            TRANSITION,
            self.scope,
            &[&fence.session_id, &fence.generation, request],
        );
        if let Some(saved) = self.get::<(i64, bool, Option<u32>)>(&k)? {
            if saved != (fence.turn_epoch, interrupted, played) {
                return Err(Error::IdempotencyConflict);
            }
            return Ok(Some(SessionFence {
                turn_epoch: fence.turn_epoch + 1,
                ..fence.clone()
            }));
        }
        if current != *fence {
            return Err(Error::StaleFence);
        }
        Ok(None)
    }
    pub(super) fn check_transition(
        &self,
        fence: &SessionFence,
        request: &str,
        played: Option<u32>,
    ) -> Result<Option<SessionFence>> {
        let retry = self.transition(fence, request, true, played)?;
        if let (None, Some(ms)) = (&retry, played) {
            self.playback(fence, Some(ms))?;
        }
        Ok(retry)
    }
    pub(super) fn advance(
        mut self,
        fence: &SessionFence,
        request: &str,
        interrupted: bool,
        token: Option<&str>,
        played: Option<u32>,
    ) -> Result<SessionFence> {
        if let Some(next) = self.transition(fence, request, interrupted, played)? {
            return Ok(next);
        }
        if !interrupted {
            self.lease(fence, token)?;
        }
        let mut delta = 1;
        if let Some(ms) = played {
            let (report, previous) = self.playback(fence, Some(ms))?;
            if report.played_ms > previous {
                self.put(turn_key(self.scope, fence, 3), &ms)?;
                delta += 1;
            }
        }
        let mut row = self.fenced(fence)?;
        row.session.fence.turn_epoch = fence.turn_epoch.checked_add(1).ok_or(Error::StaleFence)?;
        self.put(key(SESSION, self.scope, &[&fence.session_id]), &row)?;
        self.put(
            key(
                TRANSITION,
                self.scope,
                &[&fence.session_id, &fence.generation, request],
            ),
            &(fence.turn_epoch, interrupted, played),
        )?;
        let version = self
            .version()?
            .checked_add(delta)
            .ok_or(Error::VersionConflict)?;
        self.put(key(VERSION, self.scope, &[]), &version)?;
        self.commit(Priority::Voice)?;
        Ok(row.session.fence)
    }
    pub(super) fn turn(&self, fence: &SessionFence) -> Result<Option<VoiceTurn>> {
        let text = |field| -> Result<Option<String>> {
            self.snapshot
                .get(&turn_key(self.scope, fence, field))
                .map_err(map_native)?
                .map(|bytes| {
                    String::from_utf8(bytes).map_err(|_| Error::Layout("invalid turn text".into()))
                })
                .transpose()
        };
        let Some(transcript) = text(0)? else {
            return Ok(None);
        };
        Ok(Some(VoiceTurn {
            transcript,
            generated: text(1)?.ok_or_else(|| Error::Layout("incomplete native turn".into()))?,
        }))
    }
    fn alignment(&self, fence: &SessionFence) -> Result<Option<Vec<AlignmentPoint>>> {
        let Some(bytes) = self
            .snapshot
            .get(&turn_key(self.scope, fence, 2))
            .map_err(map_native)?
        else {
            return Ok(None);
        };
        let (pairs, rest) = bytes.as_chunks::<8>();
        if !rest.is_empty() || pairs.is_empty() || pairs.len() > 4096 {
            return Err(Error::Layout("invalid stored voice alignment".into()));
        }
        Ok(Some(
            pairs
                .iter()
                .map(|p| AlignmentPoint {
                    end_ms: u32::from_le_bytes(p[..4].try_into().unwrap()),
                    text_end: u32::from_le_bytes(p[4..].try_into().unwrap()) as usize,
                })
                .collect(),
        ))
    }
    fn playback(
        &self,
        fence: &SessionFence,
        requested: Option<u32>,
    ) -> Result<(VoicePlayback, u32)> {
        let turn = self.turn(fence)?.ok_or(Error::NotFound)?;
        let alignment = self
            .alignment(fence)?
            .ok_or(Error::Invalid("turn has no playback alignment"))?;
        let old = self
            .get::<u32>(&turn_key(self.scope, fence, 3))?
            .unwrap_or(0);
        let played = old.max(requested.unwrap_or(0));
        let report = runtime::playback(turn, &alignment, played)?;
        if played > report.duration_ms {
            return Err(Error::Invalid("playback exceeds aligned duration"));
        }
        Ok((report, old))
    }
    pub(super) fn finalize(
        mut self,
        fence: &SessionFence,
        turn: &VoiceTurn,
        gate: &Gate,
        token: Option<&str>,
        alignment: Option<&[AlignmentPoint]>,
    ) -> Result<()> {
        self.lease(fence, token)?;
        if let Some(saved) = self.turn(fence)? {
            return if &saved == turn && self.alignment(fence)?.as_deref() == alignment {
                Ok(())
            } else {
                Err(Error::IdempotencyConflict)
            };
        }
        let version = self.bump()?;
        self.batch
            .put(turn_key(self.scope, fence, 0), turn.transcript.as_bytes());
        self.batch
            .put(turn_key(self.scope, fence, 1), turn.generated.as_bytes());
        if let Some(alignment) = alignment {
            let mut bytes = Vec::with_capacity(alignment.len() * 8);
            for point in alignment {
                bytes.extend_from_slice(&point.end_ms.to_le_bytes());
                bytes.extend_from_slice(&(point.text_end as u32).to_le_bytes());
            }
            self.batch.put(turn_key(self.scope, fence, 2), bytes);
        }
        let conversation = self.fenced(fence)?.session.conversation_id;
        let mut k = key(HISTORY, self.scope, &[&conversation]);
        k.extend_from_slice(&(!(version as u64)).to_be_bytes());
        self.put(k, fence)?;
        self.voice_event(fence, conversation, Operation::FinalizeTurn)?;
        self.lease(fence, token)?;
        let _permit = gate.begin_commit()?;
        self.commit(Priority::Voice)
    }
    fn voice_event(
        &mut self,
        fence: &SessionFence,
        conversation: String,
        operation: Operation,
    ) -> Result<()> {
        let head_key = counter_key(TAG_HEAD, self.scope);
        let old = self.snapshot.get(&head_key).map_err(map_native)?;
        let head = decode_counter(old.as_deref())?
            .checked_add(1)
            .ok_or(Error::VersionConflict)?;
        let floor_key = counter_key(TAG_FLOOR, self.scope);
        let floor = decode_counter(
            self.snapshot
                .get(&floor_key)
                .map_err(map_native)?
                .as_deref(),
        )?;
        let keep = self
            .snapshot
            .get(&counter_key(TAG_RETENTION, self.scope))
            .map_err(map_native)?
            .as_deref()
            .map(decode_u32)
            .transpose()?
            .unwrap_or(DEFAULT_RETENTION as u32) as u64;
        let new_floor = head.saturating_sub(keep);
        if floor >= head || new_floor.saturating_sub(floor) > DEFAULT_RETENTION {
            return Err(Error::Layout("invalid native event frontier".into()));
        }
        self.batch.expect(head_key.clone(), old);
        self.batch.put(head_key, head.to_be_bytes());
        if new_floor > floor {
            for sequence in floor + 1..=new_floor {
                self.batch.delete(event_key(self.scope, sequence));
            }
            self.batch.put(floor_key, new_floor.to_be_bytes());
        }
        let mut ids = [[0; RANDOM_ID_BYTES]; 2];
        getrandom::fill(ids.as_flattened_mut()).map_err(|_| Error::Random)?;
        let topic = fence.event_topic();
        let event = event_codec::Event {
            event_id: &ids[0],
            transaction_id: &ids[1],
            occurred_at_ms: unix_seconds()? as i64 * 1000,
            collection: "voice",
            record_id: &fence.session_id,
            operation,
            conversation_id: Some(&conversation),
            topic: Some(&topic),
        };
        let value = event.encode(
            self.shard.compact_events,
            self.scope,
            self.shard.shard,
            i64::try_from(head).map_err(|_| Error::VersionConflict)?,
        )?;
        self.batch.put(event_key(self.scope, head), value);
        Ok(())
    }

    #[cfg(feature = "workflow-event-triggers")]
    fn apply_lifecycle(
        &mut self,
        fence: &SessionFence,
        transition: crate::VoiceLifecycleTransition,
        expiry_grace: Option<u64>,
    ) -> Result<bool> {
        use crate::VoiceLifecycleTransition;

        let session_key = key(SESSION, self.scope, &[&fence.session_id]);
        let mut row = self
            .get::<StoredSession>(&session_key)?
            .ok_or(Error::StaleFence)?;
        if row.session.fence != *fence {
            return Err(Error::StaleFence);
        }
        let expires_at = row.session.expires_at;
        let now = unix_seconds()?;
        if expiry_grace.is_some_and(|grace| {
            !crate::database::voice_expiry::due(expires_at, row.lease_expires, now, grace)
        }) {
            return Ok(false);
        }
        let Some(marker) = transition.apply(row.token.as_deref(), expires_at, now)? else {
            return Ok(false);
        };
        if transition == VoiceLifecycleTransition::End {
            let active_key = key(ACTIVE, self.scope, &[]);
            let mut expiries = self.get::<Vec<u64>>(&active_key)?.unwrap_or_default();
            if let Some(position) = expiries.iter().position(|expiry| *expiry == expires_at) {
                expiries.swap_remove(position);
                self.put(active_key, &expiries)?;
            }
        }
        if transition == VoiceLifecycleTransition::Cleanup {
            self.batch
                .delete(key(SNAPSHOT, self.scope, &[&fence.session_id]));
        }
        row.session.expires_at = 0;
        row.lease_expires = 0;
        row.token = Some(marker.into());
        self.put(session_key, &row)?;
        self.bump()?;
        self.voice_event(
            fence,
            row.session.conversation_id,
            Operation::VoiceLifecycle(transition),
        )?;
        Ok(true)
    }

    #[cfg(feature = "workflow-event-triggers")]
    pub(super) fn expire(
        mut self,
        fence: &SessionFence,
        grace_seconds: u64,
        coordinator: &SessionCoordinator,
    ) -> Result<bool> {
        let scope = self.scope;
        let changed = self.apply_lifecycle(
            fence,
            crate::VoiceLifecycleTransition::Expire,
            Some(grace_seconds),
        )?;
        self.commit(Priority::Bulk)?;
        if changed {
            coordinator.invalidate(scope, fence);
        }
        Ok(changed)
    }
    fn context(&self, id: &str, query: Option<Vec<f64>>, budget: usize) -> Result<VoiceContext> {
        if !(1..=65_536).contains(&budget) {
            return Err(Error::Invalid(
                "context budget must be 1 to 65536 text bytes",
            ));
        }
        let session = self.session(id)?;
        let query = query.map(runtime::unit).transpose()?;
        let mut remaining = budget;
        let mut truncated = false;
        let mut turns = Vec::new();
        for (_, bytes) in self
            .snapshot
            .scan_prefix(&key(HISTORY, self.scope, &[&session.conversation_id]), 33)
            .map_err(map_native)?
        {
            if turns.len() == 32 {
                truncated = true;
                break;
            }
            let fence: SessionFence = serde_json::from_slice(&bytes)?;
            let turn = self
                .turn(&fence)?
                .ok_or_else(|| Error::Layout("dangling native history index".into()))?;
            let heard_text = match self.alignment(&fence)? {
                Some(points) => {
                    let played = self.get(&turn_key(self.scope, &fence, 3))?.unwrap_or(0);
                    runtime::playback(
                        VoiceTurn {
                            transcript: String::new(),
                            generated: turn.generated,
                        },
                        &points,
                        played,
                    )?
                    .heard_text
                }
                None => turn.generated,
            };
            let needed = turn.transcript.len() + heard_text.len();
            if needed > remaining {
                truncated = true;
                break;
            }
            remaining -= needed;
            turns.push(VoiceContextTurn {
                fence,
                transcript: turn.transcript,
                heard_text,
            });
        }
        turns.reverse();
        let mut memories = Vec::new();
        if let Some(query) = query {
            let prefix = key(MEMORY, self.scope, &[&session.conversation_id]);
            let mut ranked = Vec::new();
            self.for_each(&prefix, 128, |_, bytes| {
                let (id, text, embedding): (String, String, Vec<f64>) =
                    serde_json::from_slice(bytes)?;
                if embedding.len() == query.len() {
                    let score = embedding.iter().zip(&query).map(|(a, b)| a * b).sum();
                    ranked.push(VoiceMemory { id, text, score });
                    ranked
                        .sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
                    ranked.truncate(9);
                }
                Ok(())
            })?;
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
            version: self.version()?,
            fence: session.fence,
            turns,
            memories,
            included_text_bytes: budget - remaining,
            truncated,
        })
    }
    // Materialize at most four bounded records at a time from the same read root.
    pub(super) fn for_each(
        &self,
        prefix: &[u8],
        max: usize,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<()>,
    ) -> Result<()> {
        let end = prefix_end(prefix);
        let mut start = prefix.to_vec();
        let mut remaining = max;
        while remaining > 0 {
            let limit = 4.min(remaining);
            let rows = self
                .snapshot
                .range(Some(&start), end.as_deref(), limit)
                .map_err(map_native)?;
            let count = rows.len();
            for (mut k, value) in rows {
                visit(&k, &value)?;
                k.push(0);
                start = k;
            }
            if count < limit {
                break;
            }
            remaining -= count;
        }
        Ok(())
    }
    pub(super) fn read(&self, action: VoiceAction) -> Result<ReadReply<VoiceResult>> {
        Ok(self.reply(match action {
            VoiceAction::PlaybackRead { fence } => {
                VoiceResult::Playback(self.playback(&fence, None)?.0)
            }
            VoiceAction::Context {
                session_id,
                query_embedding,
                budget_bytes,
            } => VoiceResult::Context(self.context(&session_id, query_embedding, budget_bytes)?),
            VoiceAction::SnapshotRead { session_id } => {
                VoiceResult::Snapshot(self.get_json(&key(SNAPSHOT, self.scope, &[&session_id]))?)
            }
            VoiceAction::ToolRead { session_id, id } => {
                self.tool(&session_id, &id)?.result(false)?
            }
            _ => return Err(Error::Invalid("expected a voice read operation")),
        }))
    }
    fn tool(&self, session: &str, id: &str) -> Result<StoredTool> {
        runtime::name(id)?;
        self.get_json(&key(TOOL, self.scope, &[session, id]))?
            .ok_or(Error::NotFound)
    }
    fn finish_tool(
        &mut self,
        k: Vec<u8>,
        mut call: StoredTool,
        success: bool,
        result: Value,
    ) -> Result<VoiceResult> {
        let encoded = runtime::encode_value(result)?;
        if let Some((saved_success, saved)) = &call.outcome {
            if *saved_success != success || saved.get() != encoded {
                return Err(Error::IdempotencyConflict);
            }
        } else {
            call.outcome = Some((success, RawValue::from_string(encoded)?));
            self.put(k, &call)?;
        }
        call.result(false)
    }
    pub(super) fn action(
        mut self,
        action: VoiceAction,
        coordinator: &SessionCoordinator,
    ) -> Result<ReadReply<VoiceResult>> {
        let gate = action
            .provider_fence()
            .map(|f| coordinator.gate(self.scope, f))
            .transpose()?;
        let mut cancel = None;
        let result = match action {
            #[cfg(feature = "workflow-event-triggers")]
            VoiceAction::SessionLifecycle { fence, transition } => {
                let changed = self.apply_lifecycle(&fence, transition, None)?;
                if changed {
                    cancel = Some(fence);
                }
                VoiceResult::Lifecycle { changed }
            }
            VoiceAction::Acquire {
                mut fence,
                previous,
                ttl_seconds,
            } => {
                if !(5..=60).contains(&ttl_seconds) {
                    return Err(Error::Invalid("lease TTL must be 5 to 60 seconds"));
                }
                let mut row = self.fenced(&fence)?;
                let now = unix_seconds()?;
                let token = if row.lease_expires > now {
                    row.token
                        .filter(|token| previous.as_ref() == Some(token))
                        .ok_or(Error::VoiceLease)?
                } else {
                    if previous.is_some() {
                        return Err(Error::VoiceLease);
                    }
                    cancel = Some(fence.clone());
                    fence.turn_epoch = fence.turn_epoch.checked_add(1).ok_or(Error::StaleFence)?;
                    self.bump()?;
                    random_hex()?
                };
                let expires_at = row.session.expires_at.min(now + u64::from(ttl_seconds));
                row.session.fence = fence.clone();
                row.token = Some(token.clone());
                row.lease_expires = expires_at;
                self.put(key(SESSION, self.scope, &[&fence.session_id]), &row)?;
                VoiceResult::Lease(VoiceLease {
                    token,
                    fence,
                    expires_at,
                })
            }
            VoiceAction::Release { fence, lease } => {
                self.lease(&fence, Some(&lease))?;
                let mut row = self.fenced(&fence)?;
                row.lease_expires = 0;
                self.put(key(SESSION, self.scope, &[&fence.session_id]), &row)?;
                cancel = Some(fence);
                VoiceResult::Applied
            }
            VoiceAction::PlaybackAck {
                fence,
                lease,
                played_ms,
            } => {
                self.lease(&fence, lease.as_deref())?;
                let (report, current) = self.playback(&fence, Some(played_ms))?;
                if report.played_ms > current {
                    self.put(turn_key(self.scope, &fence, 3), &played_ms)?;
                    self.bump()?;
                }
                VoiceResult::Playback(report)
            }
            VoiceAction::SnapshotPut {
                fence,
                lease,
                expected_version,
                value,
            } => {
                self.lease(&fence, lease.as_deref())?;
                let k = key(SNAPSHOT, self.scope, &[&fence.session_id]);
                let current = self.get_json::<VoiceSnapshot>(&k)?.map_or(0, |s| s.version);
                if expected_version.is_some_and(|v| v != current) {
                    return Err(Error::VersionConflict);
                }
                let snap = VoiceSnapshot {
                    version: current.checked_add(1).ok_or(Error::VersionConflict)?,
                    value: serde_json::from_str(&runtime::encode_value(value)?)?,
                };
                self.put(k, &snap)?;
                VoiceResult::Snapshot(Some(snap))
            }
            VoiceAction::MemoryDelete { fence, lease, id } => {
                self.lease(&fence, lease.as_deref())?;
                runtime::name(&id)?;
                let conversation = self.session(&fence.session_id)?.conversation_id;
                let k = key(MEMORY, self.scope, &[&conversation, &id]);
                if self.snapshot.get(&k).map_err(map_native)?.is_some() {
                    let count_key = key(MEMORY_COUNT, self.scope, &[&conversation]);
                    let count = self
                        .get::<u32>(&count_key)?
                        .and_then(|n| n.checked_sub(1))
                        .ok_or_else(|| Error::Layout("invalid voice memory count".into()))?;
                    self.batch.delete(k);
                    if count == 0 {
                        self.batch.delete(count_key);
                    } else {
                        self.put(count_key, &count)?;
                    }
                    self.bump()?;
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
                self.lease(&fence, lease.as_deref())?;
                runtime::name(&id)?;
                if text.is_empty() || text.len() > 4096 {
                    return Err(Error::Invalid("memory text must contain 1 to 4096 bytes"));
                }
                let conversation = self.session(&fence.session_id)?.conversation_id;
                let k = key(MEMORY, self.scope, &[&conversation, &id]);
                if self.snapshot.get(&k).map_err(map_native)?.is_none() {
                    let ck = key(MEMORY_COUNT, self.scope, &[&conversation]);
                    let count = self.get::<u32>(&ck)?.unwrap_or(0);
                    if count >= 128 {
                        return Err(Error::Overloaded);
                    }
                    self.put(ck, &(count + 1))?;
                }
                self.put(k, &(id, text, runtime::unit(embedding)?))?;
                self.bump()?;
                VoiceResult::Applied
            }
            VoiceAction::ToolBegin {
                fence,
                lease,
                id,
                tool,
                arguments,
            } => {
                self.lease(&fence, lease.as_deref())?;
                runtime::name(&id)?;
                runtime::name(&tool)?;
                let arguments = runtime::encode_value(arguments)?;
                let k = key(TOOL, self.scope, &[&fence.session_id, &id]);
                if let Some(saved) = self.get_json::<StoredTool>(&k)? {
                    if saved.tool != tool || saved.arguments.get() != arguments {
                        return Err(Error::IdempotencyConflict);
                    }
                    saved.result(false)?
                } else {
                    let call = StoredTool {
                        tool,
                        arguments: RawValue::from_string(arguments)?,
                        external_id: random_hex()?,
                        claim: random_hex()?,
                        outcome: None,
                    };
                    self.put(k, &call)?;
                    call.result(true)?
                }
            }
            VoiceAction::ToolFinish {
                session_id,
                id,
                claim,
                success,
                result,
            } => {
                let call = self.tool(&session_id, &id)?;
                if call.claim != claim {
                    return Err(Error::Forbidden);
                }
                self.finish_tool(
                    key(TOOL, self.scope, &[&session_id, &id]),
                    call,
                    success,
                    result,
                )?
            }
            VoiceAction::ToolReconcile {
                fence,
                lease,
                id,
                external_id,
                success,
                result,
            } => {
                self.lease(&fence, Some(&lease))?;
                let call = self.tool(&fence.session_id, &id)?;
                if call.external_id != external_id {
                    return Err(Error::Forbidden);
                }
                self.finish_tool(
                    key(TOOL, self.scope, &[&fence.session_id, &id]),
                    call,
                    success,
                    result,
                )?
            }
            _ => return Err(Error::Invalid("expected a voice write operation")),
        };
        let _permit = gate.as_ref().map(|g| g.begin_commit()).transpose()?;
        let scope = self.scope;
        let result = self.reply(result);
        self.commit(Priority::Voice)?;
        if let Some(fence) = cancel {
            coordinator.invalidate(scope, &fence);
        }
        Ok(result)
    }
}

impl NativeShard {
    /// Rotate active provider fences once per database open, including a recovered archive.
    pub(crate) fn recover_voice(&self) -> Result<()> {
        let now = unix_seconds()?;
        let mut start = vec![SESSION];
        let mut last_scope = None;
        loop {
            let rows = self
                .engine
                .range(Some(&start), Some(&[SESSION + 1]), 32)
                .map_err(map_native)?;
            if rows.is_empty() {
                break;
            }
            let retained = rows
                .iter()
                .map(|(k, v)| k.capacity() + v.capacity())
                .sum::<usize>()
                + rows.capacity() * size_of::<(Vec<u8>, Vec<u8>)>();
            let _scratch = self
                .engine
                .reserve_memory_class(MemoryClass::VoiceWork, retained)
                .map_err(map_native)?;
            let snapshot = self.engine.snapshot();
            let mut rotations = WriteBatch::new();
            for (mut k, bytes) in rows {
                let mut stored: StoredSession = serde_json::from_slice(&bytes)?;
                if stored.session.expires_at > now {
                    let scope = session_scope(&k)?;
                    if snapshot
                        .get(&turn_key(&scope, &stored.session.fence, 0))
                        .map_err(map_native)?
                        .is_some()
                    {
                        stored.session.fence.turn_epoch = stored
                            .session
                            .fence
                            .turn_epoch
                            .checked_add(1)
                            .ok_or(Error::StaleFence)?;
                    }
                    stored.session.fence.generation = random_hex()?;
                    stored.lease_expires = 0;
                    if last_scope.as_ref() != Some(&scope) {
                        let version_key = key(VERSION, &scope, &[]);
                        let version: i64 = snapshot
                            .get(&version_key)
                            .map_err(map_native)?
                            .map(|bytes| serde_json::from_slice(&bytes))
                            .transpose()?
                            .unwrap_or(0);
                        let next = version.checked_add(1).ok_or(Error::VersionConflict)?;
                        rotations.put(version_key, serde_json::to_vec(&next)?);
                        last_scope = Some(scope);
                    }
                    rotations.put(k.clone(), serde_json::to_vec(&stored)?);
                }
                k.push(0);
                start = k;
            }
            drop(snapshot);
            if !rotations.is_empty() {
                self.engine
                    .commit(rotations, CommitOptions::new(Priority::Voice, "system"))
                    .map_err(map_native)?;
            }
        }
        Ok(())
    }
}

fn session_scope(k: &[u8]) -> Result<Scope> {
    fn text<'a>(data: &mut &'a [u8]) -> Option<&'a str> {
        let len = u16::from_le_bytes(data.get(..2)?.try_into().ok()?) as usize;
        let (bytes, end) = data.get(2..)?.split_at_checked(len)?;
        *data = end;
        std::str::from_utf8(bytes).ok()
    }
    let mut rest = &k[1..];
    let err = || Error::Layout("invalid native voice scope".into());
    Ok(Scope {
        tenant: text(&mut rest).ok_or_else(err)?.into(),
        partition: text(&mut rest).ok_or_else(err)?.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use relay_storage_native::{Config, MemoryBudget};
    #[test]
    fn native_voice_reply_keeps_its_decode_budget_until_delivery() {
        let root = tempfile::tempdir().unwrap();
        let budget = Arc::new(MemoryBudget::new(8 * 1024 * 1024));
        let shard = NativeShard::open_with_config(
            &root.path().join("voice.native"),
            1,
            Config {
                cache_pages: 32,
                memory_budget: Some(budget.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        let scope = super::super::scope("a", "default");
        let before = budget.reserved();
        let reply = shard
            .voice_read(
                &scope,
                VoiceAction::SnapshotRead {
                    session_id: "missing".into(),
                },
            )
            .unwrap();
        assert!(budget.reserved() >= before + VOICE_SCRATCH);
        assert!(matches!(reply.take(), VoiceResult::Snapshot(None)));
        assert_eq!(budget.reserved(), before);
    }
}
