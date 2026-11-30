//! Embedded RelayDB API. Keep the database handle in trusted application code.
#![forbid(unsafe_code)]

mod backup;
mod catalog;
mod credentials;
mod database;
mod ephemeral;
mod events;
mod lifecycle;
mod maintenance;
mod memory;
mod metrics;
#[cfg(feature = "native-storage")]
mod native_adapter;
mod rebalance;
mod sqlite;
mod storage;
mod voice;
mod voice_runtime;
mod worker;
mod write_worker;

pub use credentials::{IssuedCredential, Role};
pub use database::{Database, Options, Tenant};
pub use ephemeral::{EphemeralSubscription, EphemeralValue};
pub use events::{
    ChangeEvent, EventFilter, EventPage, PartitionEvents, PartitionOffset, StreamCursor,
};
pub use lifecycle::ShardState;
pub use maintenance::{
    AuditEntry, CheckpointMode, CheckpointReport, OnlineMigration, ShardPlacement,
};
pub use memory::{Distance, MemoryEntry, MemoryHit, MemoryRequest, MemoryResult, exact_similarity};
pub use metrics::{LatencyHistogram, WriteQueueMetrics};
#[cfg(feature = "native-storage")]
pub use native_adapter::NativeShard;
pub use voice::{
    SessionFence, VoiceCancellation, VoiceFrame, VoiceFrameData, VoiceFrameReceiver, VoiceSession,
    VoiceTurn,
};
pub use voice_runtime::{
    AlignmentPoint, ToolCall, VoiceAction, VoiceContext, VoiceContextTurn, VoiceLease, VoiceMemory,
    VoicePlayback, VoiceResult, VoiceSnapshot,
};
pub use write_worker::WritePriority;

pub const DEFAULT_PARTITION: &str = "default";
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type Result<T> = std::result::Result<T, Error>;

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
    #[error("storage worker stopped before returning its result")]
    WorkerStopped,
    #[error("shard is draining or the database is in maintenance")]
    ShardUnavailable,
    #[error("shard drain timed out")]
    DrainTimeout,
    #[error("the stream cursor is expired or belongs to a different stream")]
    ResyncRequired,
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
