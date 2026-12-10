use crate::{
    AlignmentPoint, CommitReceipt, EventFilter, EventPage, MemoryRequest, MemoryResult, Mutation,
    Result, SessionFence, SqlRows, SqlValue, StreamCursor, VersionedDocument, VoiceAction,
    VoiceResult, VoiceSession, VoiceTurn, voice::Gate, voice::SessionCoordinator,
};

pub(crate) const MAX_DOCUMENT_BYTES: usize = 32 * 1024;
pub(crate) const MAX_PAGE_ROWS: u32 = 100;
pub(crate) const SNAPSHOT_BATCH_KEYS: usize = 16;

#[derive(Clone, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Scope {
    pub tenant: String,
    pub partition: String,
}

pub(crate) struct Idempotency {
    pub key: String,
    pub fingerprint: [u8; 32],
}

#[derive(Clone)]
pub(crate) struct DocumentReadFence {
    versions: [(String, String, i64); 4],
    count: usize,
    retained_until_ms: i64,
}

impl DocumentReadFence {
    pub fn new<const N: usize>(
        versions: [(String, String, i64); N],
        retained_until_ms: i64,
    ) -> Self {
        const { assert!(N > 0 && N <= 4) };
        let mut versions = versions.into_iter();
        Self {
            versions: std::array::from_fn(|_| versions.next().unwrap_or_default()),
            count: N,
            retained_until_ms,
        }
    }

    pub fn versions(&self) -> &[(String, String, i64)] {
        &self.versions[..self.count]
    }

    #[cfg(all(test, feature = "durable-workflows"))]
    pub(crate) fn retained_until_ms(&self) -> i64 {
        self.retained_until_ms
    }

    pub fn check_retained(&self) -> Result<()> {
        if crate::agent_retention::now_ms()? >= self.retained_until_ms {
            return Err(crate::Error::NotFound);
        }
        Ok(())
    }

    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self
                .versions()
                .iter()
                .map(|(collection, id, _)| collection.capacity() + id.capacity())
                .sum::<usize>()
    }
}

/// The reader owns the result and its native allocation charge until the
/// receiving future takes it (or cancellation drops the oneshot value).
pub(crate) struct ReadReply<T> {
    pub value: T,
    #[cfg(feature = "native-storage")]
    pub charge: Option<relay_storage_native::MemoryReservation>,
}
impl<T> ReadReply<T> {
    pub fn unmetered(value: T) -> Self {
        Self {
            value,
            #[cfg(feature = "native-storage")]
            charge: None,
        }
    }
    pub fn take(self) -> T {
        self.value
    }
}
pub(crate) trait ShardReader: Send {
    fn memory_snapshot(
        &mut self,
        scope: &Scope,
        discover: MemoryDiscovery<'_>,
    ) -> Result<(Vec<VersionedDocument>, bool)>;

    #[cfg(feature = "advanced-document-query")]
    fn join_documents(
        &mut self,
        scope: &Scope,
        query: &crate::document_query::join::DocumentJoin,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::document_query::join::DocumentJoinResult>>;

    #[cfg(feature = "native-multimodel")]
    fn retrieval(
        &mut self,
        scope: &Scope,
        collection: &str,
        registry: &crate::retrieval::Registry,
        request: &crate::retrieval::SearchRequest,
        ctl: &crate::graph_query::GraphControl,
    ) -> Result<ReadReply<crate::retrieval::SearchResult>>;

    #[cfg(feature = "native-multimodel")]
    fn graph_query(
        &mut self,
        scope: &Scope,
        collection: &str,
        query: &crate::GraphQuery,
        control: &crate::graph_query::GraphControl,
    ) -> Result<ReadReply<crate::GraphResult>>;
    #[cfg(feature = "native-multimodel")]
    fn model_node(
        &self,
        scope: &Scope,
        c: &str,
        id: &str,
    ) -> Result<ReadReply<Option<crate::Node>>> {
        self.native()?.node(scope, c, id)
    }
    #[cfg(feature = "native-multimodel")]
    fn model_edge(
        &self,
        scope: &Scope,
        c: &str,
        id: &str,
    ) -> Result<ReadReply<Option<crate::Edge>>> {
        self.native()?.edge(scope, c, id)
    }
    #[cfg(feature = "native-multimodel")]
    fn model_traverse(
        &self,
        scope: &Scope,
        c: &str,
        query: crate::Traversal,
    ) -> Result<ReadReply<Vec<crate::Edge>>> {
        self.native()?.traverse(scope, c, query)
    }
    #[cfg(feature = "native-multimodel")]
    fn model_embedding(
        &self,
        scope: &Scope,
        c: &str,
        id: &str,
    ) -> Result<ReadReply<Option<crate::Embedding>>> {
        self.native()?.embedding(scope, c, id)
    }
    #[cfg(feature = "native-multimodel")]
    fn model_nearest(
        &self,
        scope: &Scope,
        c: &str,
        values: &[f32],
        distance: crate::Distance,
        filter: &std::collections::BTreeMap<String, String>,
        k: usize,
    ) -> Result<ReadReply<Vec<crate::Neighbor>>> {
        self.native()?
            .nearest(scope, c, values, distance, filter, k)
    }
    #[cfg(feature = "native-storage")]
    fn native(&self) -> Result<&crate::NativeShard> {
        Err(crate::Error::Invalid("operation requires native storage"))
    }

    fn search_memory(
        &self,
        scope: &Scope,
        request: MemoryRequest,
    ) -> Result<ReadReply<MemoryResult>>;

    fn get(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<ReadReply<Option<VersionedDocument>>>;

    fn list(
        &self,
        scope: &Scope,
        collection: &str,
        after_id: &str,
        limit: u32,
    ) -> Result<ReadReply<Vec<VersionedDocument>>>;

    fn query_documents(
        &mut self,
        scope: &Scope,
        collection: &str,
        plan: &crate::document_query::DocumentPlan,
        deadline: Option<crate::request_deadline::RequestDeadline>,
        #[cfg(feature = "relayql")] schema: Option<crate::document_query::relayql::SchemaStamp>,
    ) -> Result<ReadReply<crate::document_query::DocumentQueryResult>>;

    #[cfg(feature = "relayql")]
    fn relayql_schema_stamp(
        &mut self,
        scope: &Scope,
        collection: &str,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<crate::document_query::relayql::SchemaStamp>;

    #[cfg(feature = "optimizer-statistics")]
    fn optimizer_statistics_sample(
        &mut self,
        scope: &Scope,
        collection: &str,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::document_query::optimizer_stats::Sample>>;

    #[cfg(feature = "reactive-subscriptions")]
    fn reactive_snapshot(
        &mut self,
        scope: &Scope,
        collection: &str,
        target: &crate::reactive_documents::TargetPlan,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::reactive_documents::ReactiveSnapshot>>;

    fn replay(
        &self,
        scope: &Scope,
        after: Option<&StreamCursor>,
        filter: &EventFilter,
        limit: u32,
        tail: bool,
    ) -> Result<ReadReply<EventPage>>;

    fn voice_read(&self, scope: &Scope, action: VoiceAction) -> Result<ReadReply<VoiceResult>>;

    fn voice_lease(
        &self,
        scope: &Scope,
        fence: &SessionFence,
        lease: Option<&str>,
    ) -> Result<Option<u64>>;

    fn voice_session(&self, scope: &Scope, id: &str) -> Result<VoiceSession>;

    #[cfg(feature = "workflow-event-triggers")]
    fn voice_expiry_scan(
        &self,
        scope: &Scope,
        after: &str,
        grace_seconds: u64,
    ) -> Result<crate::database::voice_expiry::ExpiryScan>;

    fn voice_check_transition(
        &self,
        scope: &Scope,
        fence: &SessionFence,
        request_id: &str,
        played_ms: Option<u32>,
    ) -> Result<Option<SessionFence>>;

    fn voice_turn(
        &self,
        scope: &Scope,
        fence: &SessionFence,
    ) -> Result<ReadReply<Option<VoiceTurn>>>;

    fn query(&mut self, sql: &str, parameters: &[SqlValue], limit: u32) -> Result<SqlRows>;
}

/// Internal ordered document view pinned to one physical shard snapshot.
pub(crate) trait DocumentSnapshot {
    fn get(&self, collection: &str, id: &str) -> Result<Option<VersionedDocument>>;
    fn list(&self, collection: &str, after: &str, limit: u32) -> Result<Vec<VersionedDocument>>;

    /// Return one row or miss per key, in caller order, within this snapshot.
    fn get_many(
        &self,
        collection: &str,
        ids: &[String],
        check: &mut dyn FnMut() -> Result<()>,
    ) -> Result<Vec<Option<VersionedDocument>>> {
        if ids.len() > SNAPSHOT_BATCH_KEYS {
            return Err(crate::Error::Overloaded);
        }
        ids.iter()
            .map(|id| {
                check()?;
                self.get(collection, id)
            })
            .collect()
    }
}

pub(crate) type MemoryDiscovery<'a> =
    Box<dyn FnOnce(&dyn DocumentSnapshot) -> Result<(Vec<VersionedDocument>, bool)> + 'a>;

pub(crate) trait ShardWriter: Send {
    #[cfg(feature = "native-multimodel")]
    fn check_finalized_turn(&self, scope: &Scope, fence: &SessionFence) -> Result<()>;
    #[cfg(feature = "native-storage")]
    fn native(&self) -> Result<&crate::NativeShard> {
        Err(crate::Error::Invalid("operation requires native storage"))
    }

    fn write_memory(&mut self, scope: &Scope, request: MemoryRequest) -> Result<MemoryResult>;
    fn sweep_expired_agent_memory(&mut self, _now: i64, _limit: u32) -> Result<usize> {
        Err(crate::Error::Invalid(
            "agent memory sweep requires SQLite shards",
        ))
    }
    fn voice_action(
        &mut self,
        scope: &Scope,
        action: VoiceAction,
        coordinator: &SessionCoordinator,
    ) -> Result<ReadReply<VoiceResult>>;

    #[cfg(feature = "workflow-event-triggers")]
    fn voice_expire(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        grace_seconds: u64,
        coordinator: &SessionCoordinator,
    ) -> Result<bool>;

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

    fn transact_with_space(
        &mut self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        disk: Option<&crate::disk_headroom::WriteGrowth>,
    ) -> Result<CommitReceipt> {
        self.transact_with_fence(scope, mutations, idempotency, disk, None)
    }

    fn transact_with_fence(
        &mut self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        disk: Option<&crate::disk_headroom::WriteGrowth>,
        read_fence: Option<&DocumentReadFence>,
    ) -> Result<CommitReceipt>;

    #[cfg(test)]
    fn transact(
        &mut self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
    ) -> Result<CommitReceipt> {
        self.transact_with_space(scope, mutations, idempotency, None)
    }

    /// Apply several independently submitted transactions with one durable
    /// commit. Each entry must retain request-level atomicity: a failure in one
    /// entry rolls back only that entry's writes.
    fn native_group_counters(&self) -> [u64; 11] {
        [0; 11]
    }

    fn transact_group(&mut self, entries: &mut [GroupEntry]) {
        for entry in entries {
            entry.result = Some(self.transact_with_space(
                &entry.scope,
                &entry.mutations,
                entry.idempotency.as_ref(),
                entry.disk.as_deref(),
            ));
        }
    }
}

pub(crate) struct GroupEntry {
    pub scope: Scope,
    pub mutations: Vec<Mutation>,
    pub idempotency: Option<Idempotency>,
    pub disk: Option<Box<crate::disk_headroom::WriteGrowth>>,
    #[cfg(feature = "native-storage")]
    pub priority: crate::WritePriority,
    #[cfg(feature = "native-storage")]
    pub admitted_bytes: usize,
    #[cfg(feature = "native-storage")]
    pub _payload_charge: Option<relay_storage_native::MemoryReservation>,
    #[cfg(feature = "native-storage")]
    pub encoded: Option<Box<crate::native_adapter::EncodedDocuments>>,
    pub result: Option<Result<CommitReceipt>>,
}
