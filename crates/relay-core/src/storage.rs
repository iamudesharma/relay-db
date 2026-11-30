use crate::{
    AlignmentPoint, CommitReceipt, EventFilter, EventPage, MemoryRequest, MemoryResult, Mutation,
    Result, SessionFence, SqlRows, SqlValue, StreamCursor, VersionedDocument, VoiceAction,
    VoiceResult, VoiceSession, VoiceTurn, voice::Gate, voice::SessionCoordinator,
};

pub(crate) const MAX_DOCUMENT_BYTES: usize = 32 * 1024;
pub(crate) const MAX_PAGE_ROWS: u32 = 100;

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) struct Scope {
    pub tenant: String,
    pub partition: String,
}

pub(crate) struct Idempotency {
    pub key: String,
    pub fingerprint: [u8; 32],
}

pub(crate) trait ShardReader: Send {
    fn search_memory(&self, scope: &Scope, request: MemoryRequest) -> Result<MemoryResult>;

    fn get(&self, scope: &Scope, collection: &str, id: &str) -> Result<Option<VersionedDocument>>;

    fn list(
        &self,
        scope: &Scope,
        collection: &str,
        after_id: &str,
        limit: u32,
    ) -> Result<Vec<VersionedDocument>>;

    fn replay(
        &self,
        scope: &Scope,
        after: Option<&StreamCursor>,
        filter: &EventFilter,
        limit: u32,
        tail: bool,
    ) -> Result<EventPage>;

    fn voice_read(&self, scope: &Scope, action: VoiceAction) -> Result<VoiceResult>;

    fn voice_lease(
        &self,
        scope: &Scope,
        fence: &SessionFence,
        lease: Option<&str>,
    ) -> Result<Option<u64>>;

    fn voice_session(&self, scope: &Scope, id: &str) -> Result<VoiceSession>;

    fn voice_check_transition(
        &self,
        scope: &Scope,
        fence: &SessionFence,
        request_id: &str,
        played_ms: Option<u32>,
    ) -> Result<Option<SessionFence>>;

    fn voice_turn(&self, scope: &Scope, fence: &SessionFence) -> Result<Option<VoiceTurn>>;

    fn query(&mut self, sql: &str, parameters: &[SqlValue], limit: u32) -> Result<SqlRows>;
}

pub(crate) trait ShardWriter: Send {
    fn write_memory(&mut self, scope: &Scope, request: MemoryRequest) -> Result<MemoryResult>;
    fn voice_action(
        &mut self,
        scope: &Scope,
        action: VoiceAction,
        coordinator: &SessionCoordinator,
    ) -> Result<VoiceResult>;

    fn voice_open(
        &mut self,
        scope: &Scope,
        id: &str,
        conversation: &str,
        ttl: u64,
    ) -> Result<VoiceSession>;

    fn voice_advance(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        request_id: &str,
        interrupted: bool,
        lease: Option<&str>,
        played_ms: Option<u32>,
    ) -> Result<SessionFence>;

    fn voice_commit(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        turn: &VoiceTurn,
        gate: &Gate,
        lease: Option<&str>,
        alignment: Option<&[AlignmentPoint]>,
    ) -> Result<()>;

    fn transact(
        &mut self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
    ) -> Result<CommitReceipt>;

    /// Apply several independently submitted transactions with one durable
    /// commit. Each entry must retain request-level atomicity: a failure in one
    /// entry rolls back only that entry's writes.
    fn native_group_counters(&self) -> [u64; 10] {
        [0; 10]
    }

    fn transact_group(&mut self, entries: &mut [GroupEntry]) {
        for entry in entries {
            entry.result =
                Some(self.transact(&entry.scope, &entry.mutations, entry.idempotency.as_ref()));
        }
    }
}

pub(crate) struct GroupEntry {
    pub scope: Scope,
    pub mutations: Vec<Mutation>,
    pub idempotency: Option<Idempotency>,
    #[cfg(feature = "native-storage")]
    pub admitted_bytes: usize,
    pub result: Option<Result<CommitReceipt>>,
}
