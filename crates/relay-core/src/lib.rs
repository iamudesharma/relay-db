//! Embedded RelayDB API. Keep the database handle in trusted application code.
#![forbid(unsafe_code)]

mod agent_retention;
mod backup;
mod catalog;
mod credentials;
mod database;
mod derived_vector_files;
mod disk_headroom;
mod ephemeral;
mod events;
#[cfg(feature = "native-multimodel")]
pub mod graph_query;
#[cfg(feature = "native-multimodel")]
mod graph_store;
#[cfg(feature = "native-multimodel")]
pub use graph_store::{
    GraphEdgeRecord, GraphNodeRecord, GraphResolution, IdentityAuditAction, IdentityAuditEntry,
};
mod lifecycle;
mod maintenance;
mod memory;
mod metrics;
#[cfg(feature = "native-storage")]
mod native_adapter;
#[cfg(feature = "native-shared-wal")]
mod native_durability;
mod native_resources;
mod permit_timing;
mod rebalance;
mod request_deadline;
#[cfg(feature = "native-multimodel")]
pub mod retrieval;
pub mod retrieval_text;
#[cfg(feature = "native-multimodel")]
pub mod retrieval_vector;
#[cfg(feature = "sqlite-backend")]
mod sqlite;
mod storage;
mod transaction_fingerprint;
#[path = "retrieval_vector/quantized.rs"]
mod vector_quantized;
mod voice;
mod voice_runtime;
mod worker;
mod write_worker;

pub use backup::backup_is_published;
pub use catalog::agent_identity::{AgentIdentity, AgentIdentityPage};
pub use credentials::{CredentialPage, CredentialSummary, IssuedCredential, Role};
#[cfg(feature = "native-storage")]
pub use database::NativeShardDiagnostics;
pub use database::document_query;
#[cfg(feature = "durable-jobs")]
pub use database::durable_jobs;
#[cfg(feature = "native-multimodel")]
pub use database::graph_memory;
#[cfg(feature = "native-multimodel")]
pub use database::graph_references::{GraphReference, ResolvedGraphReference};
#[cfg(feature = "native-multimodel")]
pub use database::graphrag;
#[cfg(feature = "materialized-queries")]
pub use database::materialized_query;
#[cfg(feature = "native-storage")]
pub use database::native_tenant::IndexScan;
pub use database::persistent_memory;
#[cfg(feature = "reactive-subscriptions")]
pub use database::reactive_documents;
#[cfg(feature = "workflow-event-triggers")]
pub use database::voice_expiry::VoiceExpiryPage;
pub use database::{Database, Options, Tenant};
pub use ephemeral::{EphemeralSubscription, EphemeralValue};
pub use events::{
    ChangeEvent, EventFilter, EventPage, PartitionEvents, PartitionOffset, StreamCursor,
};
#[cfg(feature = "native-multimodel")]
pub use graph_query::{
    ConflictOrder, FactValidity, GraphCandidates, GraphData, GraphHistoryEntry, GraphLimits,
    GraphOperation, GraphPath, GraphQuery, GraphResult, GraphStep, GraphVectorCoverage,
    GraphVectorQuery, GraphWork, HistoricalRecord, NodeFilter, PreferencePolicy,
    ProductConstraints, ProductMatch, RankedEdge, RankedEntity, RankedExpansion, TraversalOrder,
    VectorEvidence,
};
pub use lifecycle::ShardState;
pub use maintenance::{
    AuditEntry, CheckpointMode, CheckpointReport, OnlineMigration, ShardPlacement, SqliteDurability,
};
pub use memory::{Distance, MemoryEntry, MemoryHit, MemoryRequest, MemoryResult, exact_similarity};
#[cfg(feature = "native-storage")]
pub use metrics::NativeReadTiming;
pub use metrics::{
    LatencyHistogram, SearchAdmissionMetrics, WriteBudgetMetrics, WriteQueueMetrics,
};
#[cfg(feature = "native-storage")]
pub use native_adapter::indexes::{IndexDefinition, IndexField, IndexKind, IndexPredicate};
#[cfg(feature = "native-multimodel")]
pub use native_adapter::models::{
    Direction, Edge, Embedding, Fact, ModelMutation, Neighbor, Node, Traversal,
};
#[cfg(feature = "native-storage")]
pub use native_adapter::{NativeDocumentBytes, NativeShard};
#[cfg(feature = "native-shared-wal")]
pub use native_durability::{
    NativeDurability, NativeDurabilityStats, NativeSegmentRetention, NativeWalRetention,
};
pub use permit_timing::{
    PermitAction, PermitEvent, PermitPoolKind, PermitSnapshot, PermitStage, PermitStageEvent,
    PermitTiming, PermitWork,
};
#[cfg(all(feature = "benchmark-write-trace", feature = "native-storage"))]
#[doc(hidden)]
pub use relay_storage_native::benchmark_trace as native_benchmark_trace;
pub use request_deadline::with_request_deadline;
pub use voice::{
    SessionFence, VoiceCancellation, VoiceFrame, VoiceFrameData, VoiceFrameReceiver, VoiceSession,
    VoiceTurn,
};
#[cfg(feature = "workflow-event-triggers")]
pub use voice_runtime::VoiceLifecycleTransition;
pub use voice_runtime::{
    AlignmentPoint, ToolCall, VoiceAction, VoiceContext, VoiceContextTurn, VoiceLease, VoiceMemory,
    VoicePlayback, VoiceResult, VoiceSnapshot,
};
pub use worker::RequestReadTiming;
pub use write_worker::WritePriority;

pub const DEFAULT_PARTITION: &str = "default";
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type Result<T> = std::result::Result<T, Error>;

/// Bounded graph rejection sites. Values carry no identifiers, contents or
/// system-wide occupancy, so callers can inspect their own failed request.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum GraphOverloadReason {
    SearchSlots,
    ContextSlots,
    CatalogQueue,
    ReaderQueue,
    ShardLoad,
    RequestReservation,
    GraphReservation,
    StorageReadReservation,
    Allocation,
    QueryMemory,
    DecodeScratch,
    ResultBytes,
    ContextTokens,
    VisitedNodes,
    TraversedEdges,
    IntermediateItems,
    Deadline,
    Cancelled,
    #[serde(other)]
    Unknown,
}

#[cfg(feature = "native-multimodel")]
impl GraphOverloadReason {
    pub(crate) fn classify(self, error: Error) -> Error {
        match error {
            Error::Overloaded => Error::GraphOverload(self),
            other => other,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid input: {0}")]
    Invalid(&'static str),
    #[error("authentication failed")]
    Unauthorized,
    #[error("credential does not grant access to this operation")]
    Forbidden,
    #[error("data directory is locked")]
    DataDirInUse,
    #[error("record or shard already exists")]
    Conflict,
    #[error("record is absent or its version has changed")]
    VersionConflict,
    #[error("idempotency key was already committed with a different request")]
    IdempotencyConflict,
    #[error("record, partition, tenant or shard does not exist")]
    NotFound,
    #[error("worker queue is full; retry after backoff")]
    Overloaded,
    #[error("graph query exceeded its resource limit ({0:?})")]
    GraphOverload(GraphOverloadReason),
    #[error("storage worker stopped before returning its result")]
    WorkerStopped,
    #[error("request deadline expired")]
    DeadlineExceeded,
    #[error("request deadline expired after write execution started")]
    WriteOutcomeUnknown,
    #[error("shard is draining or the database is in maintenance")]
    ShardUnavailable,
    #[error("shard drain timed out")]
    DrainTimeout,
    #[error("the stream cursor is expired or belongs to a different stream")]
    ResyncRequired,
    #[error("the prepared query handle must be prepared again")]
    PreparedQueryStale,
    #[error("ephemeral subscription lagged; refresh its current state")]
    EphemeralGap,
    #[error("the voice session generation or turn epoch is stale")]
    StaleFence,
    #[error("voice ownership lease is missing, stale, or held by another worker")]
    VoiceLease,
    #[error("voice frame sequence is stale or duplicated")]
    VoiceFrameOrder,
    #[error("voice frame subscriber fell behind")]
    VoiceFrameGap,
    #[error("invalid database layout: {0}")]
    Layout(String),
    #[error("could not generate a secure API key")]
    Random,
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("SQLite could not grow storage. Free capacity before retrying.")]
    StorageFull,
    #[error("storage error: {0}")]
    Storage(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Document {
    pub id: String,
    pub body: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct VersionedDocument {
    #[serde(flatten)]
    pub document: Document,
    pub version: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct PartitionDocument {
    pub partition_id: String,
    pub document: Option<VersionedDocument>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CommitReceipt {
    pub committed: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Mutation {
    Insert {
        collection: String,
        document: Document,
    },
    Update {
        collection: String,
        document: Document,
    },
    Upsert {
        collection: String,
        document: Document,
    },
    CompareAndSwap {
        collection: String,
        document: Document,
        expected_version: i64,
    },
    Delete {
        collection: String,
        id: String,
    },
}

pub type ShardId = u32;

#[derive(Debug, Serialize)]
pub struct SqlRows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<SqlValue>>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(untagged)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}
