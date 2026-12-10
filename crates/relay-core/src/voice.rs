use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU8, Ordering},
    },
};

#[cfg(feature = "native-storage")]
use relay_storage_native::MemoryClass;
#[cfg(feature = "sqlite-backend")]
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, watch};

use crate::{Error, Result, credentials::unix_seconds, storage::Scope};

const CANCELLED: u8 = 1;
const COMMITTING: u8 = 2;
const MAX_GATES: usize = 4096;

#[cfg(feature = "sqlite-backend")]
pub(crate) const MIGRATION: &str = "
CREATE TABLE voice_sessions (
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, session_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL, generation TEXT NOT NULL, turn_epoch INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, partition_id, session_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE voice_transitions (
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, session_id TEXT NOT NULL,
    generation TEXT NOT NULL, request_id TEXT NOT NULL, previous_epoch INTEGER NOT NULL,
    interrupted INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, partition_id, session_id, generation, request_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE voice_turns (
    tenant_id TEXT NOT NULL, partition_id TEXT NOT NULL, session_id TEXT NOT NULL,
    generation TEXT NOT NULL, turn_epoch INTEGER NOT NULL,
    transcript TEXT NOT NULL, generated TEXT NOT NULL,
    PRIMARY KEY (tenant_id, partition_id, session_id, generation, turn_epoch)
) STRICT, WITHOUT ROWID;";

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionFence {
    pub session_id: String,
    pub generation: String,
    pub turn_epoch: i64,
}

impl SessionFence {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.session_id.capacity() + self.generation.capacity()
    }
    pub(crate) fn event_topic(&self) -> String {
        format!("{}/{}", self.generation, self.turn_epoch)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct VoiceSession {
    pub fence: SessionFence,
    pub conversation_id: String,
    pub expires_at: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VoiceTurn {
    pub transcript: String,
    pub generated: String,
}

struct CachedGate {
    gate: Weak<Gate>,
    #[cfg(feature = "native-storage")]
    _key_memory: Option<relay_storage_native::MemoryReservation>,
}

pub(crate) struct SessionCoordinator {
    gates: Mutex<HashMap<(Scope, SessionFence), CachedGate>>,
    #[cfg(feature = "native-storage")]
    budget: Option<Arc<relay_storage_native::MemoryBudget>>,
    frame_bytes: Arc<Semaphore>,
}

impl SessionCoordinator {
    pub(crate) fn new(
        #[cfg(feature = "native-storage")] budget: Option<Arc<relay_storage_native::MemoryBudget>>,
    ) -> Self {
        Self {
            gates: Mutex::default(),
            #[cfg(feature = "native-storage")]
            budget,
            frame_bytes: Arc::new(Semaphore::new(8 * 1024 * 1024)),
        }
    }

    pub fn interrupt_scope(&self, tenant: &str, partition: Option<&str>) {
        let gates = self.gates.lock().expect("voice coordinator mutex poisoned");
        for ((scope, _), entry) in gates.iter() {
            if scope.tenant == tenant
                && partition.is_none_or(|id| scope.partition == id)
                && let Some(gate) = entry.gate.upgrade()
            {
                gate.interrupt();
            }
        }
    }

    pub fn invalidate(&self, scope: &Scope, fence: &SessionFence) {
        if let Some(gate) = self
            .gates
            .lock()
            .expect("voice coordinator mutex poisoned")
            .get(&(scope.clone(), fence.clone()))
            .and_then(|entry| entry.gate.upgrade())
        {
            gate.interrupt();
        }
    }

    pub fn gate(&self, scope: &Scope, fence: &SessionFence) -> Result<Arc<Gate>> {
        let mut gates = self.gates.lock().expect("voice coordinator mutex poisoned");
        let key = (scope.clone(), fence.clone());
        if let Some(gate) = gates.get(&key).and_then(|entry| entry.gate.upgrade()) {
            return Ok(gate);
        }
        if gates.len() >= MAX_GATES {
            gates.retain(|_, entry| entry.gate.strong_count() != 0);
            if gates.len() >= MAX_GATES {
                return Err(Error::Overloaded);
            }
        }
        #[cfg(feature = "native-storage")]
        let (key_memory, gate_memory) = {
            let key_bytes = scope.tenant.len()
                + scope.partition.len()
                + fence.session_id.len()
                + fence.generation.len()
                + size_of::<(Scope, SessionFence, CachedGate)>() * 2;
            // A weak entry retains its key after all receivers leave. Its gate,
            // cancellation watch and 16 broadcast slots have a separate lifetime.
            let reserve = || -> relay_storage_native::Result<_> {
                let charge = |bytes| {
                    self.budget
                        .as_ref()
                        .map(|budget| budget.reserve_class(MemoryClass::VoiceSession, bytes))
                        .transpose()
                };
                Ok((charge(key_bytes)?, charge(4096)?))
            };
            match reserve() {
                Ok(charges) => charges,
                Err(_) => {
                    gates.retain(|_, entry| entry.gate.strong_count() != 0);
                    gates.shrink_to_fit();
                    reserve().map_err(|_| Error::Overloaded)?
                }
            }
        };
        let gate = Arc::new(Gate {
            state: AtomicU8::new(0),
            cancellation: watch::channel(false).0,
            frames: broadcast::channel(16).0,
            last_frame: Mutex::default(),
            frame_bytes: self.frame_bytes.clone(),
            #[cfg(feature = "native-storage")]
            budget: self.budget.clone(),
            #[cfg(feature = "native-storage")]
            _memory: gate_memory,
        });
        gates.insert(
            key,
            CachedGate {
                gate: Arc::downgrade(&gate),
                #[cfg(feature = "native-storage")]
                _key_memory: key_memory,
            },
        );
        Ok(gate)
    }
}

impl Drop for SessionCoordinator {
    fn drop(&mut self) {
        for entry in self
            .gates
            .get_mut()
            .expect("voice coordinator mutex poisoned")
            .values()
        {
            if let Some(gate) = entry.gate.upgrade() {
                gate.interrupt();
            }
        }
    }
}

pub(crate) struct Gate {
    #[cfg(feature = "native-storage")]
    budget: Option<Arc<relay_storage_native::MemoryBudget>>,
    #[cfg(feature = "native-storage")]
    _memory: Option<relay_storage_native::MemoryReservation>,
    state: AtomicU8,
    cancellation: watch::Sender<bool>,
    frames: broadcast::Sender<Arc<BufferedFrame>>,
    frame_bytes: Arc<Semaphore>,
    last_frame: Mutex<Option<u32>>,
}

impl Gate {
    pub fn interrupt(&self) {
        if self.state.fetch_or(CANCELLED, Ordering::AcqRel) & CANCELLED == 0 {
            self.cancellation.send_replace(true);
        }
    }

    pub fn begin_commit(&self) -> Result<CommitGuard<'_>> {
        self.state
            .compare_exchange(0, COMMITTING, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::StaleFence)?;
        Ok(CommitGuard(self))
    }

    pub fn subscribe(self: Arc<Self>, expires_at: u64) -> VoiceCancellation {
        VoiceCancellation {
            cancellation: self.cancellation.subscribe(),
            expires_at,
            _gate: self,
        }
    }
}

pub(crate) struct CommitGuard<'a>(&'a Gate);

impl Drop for CommitGuard<'_> {
    fn drop(&mut self) {
        self.0.state.fetch_and(!COMMITTING, Ordering::Release);
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum VoiceFrameData {
    Transcript {
        text: String,
    },
    Token {
        text: String,
    },
    /// Encoded audio supplied by the provider adapter.
    Audio {
        bytes: Vec<u8>,
    },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VoiceFrame {
    pub fence: SessionFence,
    pub sequence: u32,
    pub data: VoiceFrameData,
}

struct BufferedFrame {
    frame: Arc<VoiceFrame>,
    _bytes: OwnedSemaphorePermit,
    #[cfg(feature = "native-storage")]
    _memory: Option<relay_storage_native::MemoryReservation>,
}

impl VoiceFrame {
    fn queue_bytes(&self) -> Result<u32> {
        let capacity = match &self.data {
            VoiceFrameData::Transcript { text } | VoiceFrameData::Token { text } => text.capacity(),
            VoiceFrameData::Audio { bytes } => bytes.capacity(),
        };
        let bytes = capacity
            .saturating_add(self.fence.session_id.capacity())
            .saturating_add(self.fence.generation.capacity())
            .saturating_add(1024);
        u32::try_from(bytes).map_err(|_| Error::Overloaded)
    }

    pub(crate) fn validate_size(&self) -> Result<()> {
        let bytes = match &self.data {
            VoiceFrameData::Transcript { text } | VoiceFrameData::Token { text } => text.len(),
            VoiceFrameData::Audio { bytes } => bytes.len(),
        };
        if !(1..=8192).contains(&bytes) {
            return Err(Error::Invalid("voice frames must contain 1 to 8192 bytes"));
        }
        Ok(())
    }
}

impl Gate {
    pub fn publish(&self, frame: VoiceFrame, lease_expiry: Option<u64>) -> Result<()> {
        let mut last = self.last_frame.lock().expect("voice frames mutex poisoned");
        if self.state.load(Ordering::Acquire) & CANCELLED != 0 {
            return Err(Error::StaleFence);
        }
        if let Some(expiry) = lease_expiry
            && unix_seconds()? >= expiry
        {
            return Err(Error::VoiceLease);
        }
        if last.is_some_and(|previous| previous >= frame.sequence) {
            return Err(Error::VoiceFrameOrder);
        }
        let sequence = frame.sequence;
        if self.frames.receiver_count() > 0 {
            let size = frame.queue_bytes()?;
            let bytes = self
                .frame_bytes
                .clone()
                .try_acquire_many_owned(size)
                .map_err(|_| Error::Overloaded)?;
            #[cfg(feature = "native-storage")]
            let memory = self
                .budget
                .as_ref()
                .map(|b| b.reserve_class(MemoryClass::VoiceMedia, size as usize))
                .transpose()
                .map_err(|_| Error::Overloaded)?;
            let _ = self.frames.send(Arc::new(BufferedFrame {
                frame: Arc::new(frame),
                _bytes: bytes,
                #[cfg(feature = "native-storage")]
                _memory: memory,
            }));
        }
        *last = Some(sequence);
        Ok(())
    }

    pub fn frames(self: Arc<Self>, expires_at: u64) -> VoiceFrameReceiver {
        VoiceFrameReceiver {
            frames: self.frames.subscribe(),
            cancellation: self.subscribe(expires_at),
        }
    }
}

pub struct VoiceFrameReceiver {
    frames: broadcast::Receiver<Arc<BufferedFrame>>,
    cancellation: VoiceCancellation,
}

impl VoiceFrameReceiver {
    pub async fn recv(&mut self) -> Result<Arc<VoiceFrame>> {
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => Err(Error::StaleFence),
            frame = self.frames.recv() => match frame {
                Ok(frame) if !self.cancellation.is_cancelled() => Ok(frame.frame.clone()),
                Ok(_) => Err(Error::StaleFence),
                Err(broadcast::error::RecvError::Lagged(_)) => Err(Error::VoiceFrameGap),
                Err(broadcast::error::RecvError::Closed) => Err(Error::WorkerStopped),
            },
        }
    }
}

pub struct VoiceCancellation {
    cancellation: watch::Receiver<bool>,
    expires_at: u64,
    _gate: Arc<Gate>,
}

impl VoiceCancellation {
    pub async fn cancelled(&mut self) {
        let expiration = unix_seconds().map_or(0, |now| self.expires_at.saturating_sub(now));
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_secs(expiration)) => {},
            _ = self.cancellation.wait_for(|value| *value) => {},
        }
    }

    /// Run an async provider stage until it completes, the turn changes, or the lease expires.
    pub async fn run<T>(&mut self, stage: impl std::future::Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            _ = self.cancelled() => None,
            finished = stage => Some(finished),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancellation.borrow() || unix_seconds().is_ok_and(|now| now >= self.expires_at)
    }
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn stored_session(db: &Connection, scope: &Scope, id: &str) -> Result<VoiceSession> {
    db.query_row(
        "SELECT conversation_id,generation,turn_epoch,expires_at FROM voice_sessions
         WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
        params![scope.tenant, scope.partition, id],
        |r| {
            Ok(VoiceSession {
                fence: SessionFence {
                    session_id: id.into(),
                    generation: r.get(1)?,
                    turn_epoch: r.get(2)?,
                },
                conversation_id: r.get(0)?,
                expires_at: r.get::<_, i64>(3)? as u64,
            })
        },
    )
    .optional()?
    .ok_or(Error::NotFound)
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn session(db: &Connection, scope: &Scope, id: &str) -> Result<VoiceSession> {
    let session = stored_session(db, scope, id)?;
    if session.expires_at <= unix_seconds()? {
        return Err(Error::NotFound);
    }
    Ok(session)
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn open(
    db: &Connection,
    scope: &Scope,
    id: &str,
    conversation: &str,
    ttl: u64,
) -> Result<VoiceSession> {
    let now = unix_seconds()?;
    let active = match session(db, scope, id) {
        Ok(active) => Some(active),
        Err(Error::NotFound) => None,
        Err(error) => return Err(error),
    };
    if let Some(active) = active {
        return if active.conversation_id == conversation {
            Ok(active)
        } else {
            Err(Error::Conflict)
        };
    }
    let count: u32 = db.query_row(
        "SELECT count(*) FROM voice_sessions WHERE tenant_id=?1 AND partition_id=?2 AND expires_at>?3",
        params![scope.tenant, scope.partition, now as i64], |r| r.get(0),
    )?;
    if count >= 256 {
        return Err(Error::Overloaded);
    }
    let changed = db.execute(
        "INSERT INTO voice_sessions (tenant_id,partition_id,session_id,conversation_id,generation,turn_epoch,expires_at) VALUES (?1,?2,?3,?4,lower(hex(randomblob(16))),0,?5)
         ON CONFLICT (tenant_id,partition_id,session_id) DO UPDATE SET generation=excluded.generation,
           turn_epoch=0,expires_at=excluded.expires_at,lease_token=NULL,lease_expires_at=0
         WHERE voice_sessions.conversation_id=excluded.conversation_id",
        params![scope.tenant, scope.partition, id, conversation, (now + ttl) as i64],
    )?;
    if changed == 0 {
        return Err(Error::Conflict);
    }
    session(db, scope, id)
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn check_transition(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
    request_id: &str,
    interrupted: bool,
    played_ms: Option<u32>,
) -> Result<Option<SessionFence>> {
    let current = session(db, scope, &fence.session_id)
        .map_err(stale_if_missing)?
        .fence;
    if current.generation != fence.generation {
        return Err(Error::StaleFence);
    }
    if let Some((previous, was_interrupted, prior_played)) = db.query_row(
        "SELECT previous_epoch,interrupted,played_ms FROM voice_transitions
         WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3 AND generation=?4 AND request_id=?5",
        params![scope.tenant, scope.partition, fence.session_id, fence.generation, request_id],
        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?, r.get::<_, Option<u32>>(2)?)),
    ).optional()? {
        if previous != fence.turn_epoch || was_interrupted != interrupted || prior_played != played_ms {
            return Err(Error::IdempotencyConflict);
        }
        return Ok(Some(SessionFence { turn_epoch: previous + 1, ..fence.clone() }));
    }
    if current != *fence {
        return Err(Error::StaleFence);
    }
    Ok(None)
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn advance(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
    request_id: &str,
    interrupted: bool,
    played_ms: Option<u32>,
) -> Result<SessionFence> {
    if let Some(next) = check_transition(db, scope, fence, request_id, interrupted, played_ms)? {
        return Ok(next);
    }
    let epoch = fence.turn_epoch.checked_add(1).ok_or(Error::StaleFence)?;
    db.execute(
        "UPDATE voice_sessions SET turn_epoch=?4 WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3",
        params![scope.tenant, scope.partition, fence.session_id, epoch],
    )?;
    db.execute(
        "INSERT INTO voice_transitions VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            scope.tenant,
            scope.partition,
            fence.session_id,
            fence.generation,
            request_id,
            fence.turn_epoch,
            interrupted,
            played_ms
        ],
    )?;
    Ok(SessionFence {
        turn_epoch: epoch,
        ..fence.clone()
    })
}

pub(crate) fn stale_if_missing(error: Error) -> Error {
    if matches!(error, Error::NotFound) {
        Error::StaleFence
    } else {
        error
    }
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn verify(db: &Connection, scope: &Scope, fence: &SessionFence) -> Result<()> {
    let current = session(db, scope, &fence.session_id).map_err(stale_if_missing)?;
    if current.fence != *fence {
        return Err(Error::StaleFence);
    }
    Ok(())
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn saved_turn(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
) -> Result<Option<VoiceTurn>> {
    Ok(db.query_row(
        "SELECT transcript,generated FROM voice_turns
         WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3 AND generation=?4 AND turn_epoch=?5",
        params![scope.tenant, scope.partition, fence.session_id, fence.generation, fence.turn_epoch],
        |r| Ok(VoiceTurn { transcript: r.get(0)?, generated: r.get(1)? }),
    ).optional()?)
}

#[cfg(feature = "sqlite-backend")]
pub(crate) fn insert_turn(
    db: &Connection,
    scope: &Scope,
    fence: &SessionFence,
    turn: &VoiceTurn,
    alignment: Option<&str>,
    order: i64,
) -> Result<()> {
    db.execute(
        "INSERT INTO voice_turns
         (tenant_id,partition_id,session_id,generation,turn_epoch,transcript,generated,alignment,context_order,conversation_id)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,
           (SELECT conversation_id FROM voice_sessions WHERE tenant_id=?1 AND partition_id=?2 AND session_id=?3))",
        params![
            scope.tenant,
            scope.partition,
            fence.session_id,
            fence.generation,
            fence.turn_epoch,
            turn.transcript,
            turn.generated,
            alignment,
            order
        ],
    )?;
    Ok(())
}

#[cfg(all(test, feature = "native-storage"))]
mod budget_tests {
    use super::*;

    #[test]
    fn frame_admission_owns_bytes_through_fanout_and_preserves_retry_sequence() {
        let budget = Arc::new(relay_storage_native::MemoryBudget::new(32_768));
        let coordinator = SessionCoordinator::new(Some(budget.clone()));
        let scope = Scope {
            tenant: "calls".into(),
            partition: "main".into(),
        };
        let fence = SessionFence {
            session_id: "s".into(),
            generation: "0".repeat(32),
            turn_epoch: 0,
        };
        let gate = coordinator.gate(&scope, &fence).unwrap();
        let mut reader = gate.frames.subscribe();
        let baseline = budget.reserved();
        assert!(baseline >= 4096);
        assert_eq!(
            budget.breakdown().class(MemoryClass::VoiceSession).reserved,
            baseline
        );
        let pressure = budget.reserve(budget.capacity() - baseline).unwrap();
        let packet = VoiceFrame {
            fence,
            sequence: 1,
            data: VoiceFrameData::Audio {
                bytes: vec![4; 8192],
            },
        };
        assert!(matches!(
            gate.publish(packet.clone(), None),
            Err(Error::Overloaded)
        ));
        drop(pressure);
        gate.publish(packet, None).unwrap();
        assert!(budget.reserved() >= baseline + 8192);
        assert!(budget.breakdown().class(MemoryClass::VoiceMedia).reserved >= 8192);
        let delivered = reader.try_recv().unwrap();
        assert_eq!(delivered.frame.sequence, 1);
        drop(delivered);
        assert_eq!(budget.reserved(), baseline);
        assert_eq!(
            budget.breakdown().class(MemoryClass::VoiceMedia).reserved,
            0
        );
        drop(gate);
        drop(coordinator);
        assert_eq!(budget.reserved(), 0);
    }
}
