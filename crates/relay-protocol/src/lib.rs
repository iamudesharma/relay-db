//! Versioned JSON request and response envelopes shared by RelayDB transports.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;

pub use relay_core::document_query::RelayQlParameterType;
use relay_core::persistent_memory::{MemoryScope, PersistentMemoryRequest};
use relay_core::{AlignmentPoint, MemoryRequest, SessionFence, VoiceAction, VoiceFrame, VoiceTurn};
use relay_core::{
    EphemeralValue, EventFilter, EventPage, Mutation, PartitionEvents, PartitionOffset,
    StreamCursor, WritePriority,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(feature = "graph")]
pub use relay_core::{
    GraphQuery as WireGraphQuery, GraphReference as WireGraphReference,
    ModelMutation as WireModelMutation,
};
#[cfg(not(feature = "graph"))]
pub type WireGraphQuery = Value;
#[cfg(feature = "graph")]
pub type WireGraphMemoryQuery = relay_core::graph_memory::GraphMemoryQuery;
#[cfg(not(feature = "graph"))]
pub type WireGraphMemoryQuery = Value;
#[cfg(feature = "graph")]
pub type WireIntelligentContextQuery = relay_core::graph_memory::IntelligentContextQuery;
#[cfg(not(feature = "graph"))]
pub type WireIntelligentContextQuery = Value;
#[cfg(feature = "unified-agent-context")]
pub type WireUnifiedAgentContextQuery = relay_core::graph_memory::unified::UnifiedAgentContextQuery;
#[cfg(not(feature = "unified-agent-context"))]
pub type WireUnifiedAgentContextQuery = Value;
#[cfg(feature = "reactive-subscriptions")]
pub type WireReactiveQuery = relay_core::reactive_documents::ReactiveQuery;
#[cfg(not(feature = "reactive-subscriptions"))]
pub type WireReactiveQuery = Value;
#[cfg(feature = "graph")]
pub type WireGraphRagRequest = relay_core::graphrag::GraphRagRequest;
#[cfg(not(feature = "graph"))]
pub type WireGraphRagRequest = Value;
#[cfg(feature = "graph")]
pub type WireSearchRequest = relay_core::retrieval::SearchRequest;
#[cfg(not(feature = "graph"))]
pub type WireSearchRequest = Value;
#[cfg(not(feature = "graph"))]
pub type WireGraphReference = Value;
#[cfg(not(feature = "graph"))]
pub type WireModelMutation = Value;

pub const VERSION: u32 = 1;
pub const MAX_MESSAGE_BYTES: usize = 512 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub version: u32,
    pub request_id: String,
    pub command: Command,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Get {
        collection: String,
        id: String,
    },
    List {
        collection: String,
        after_id: Option<String>,
        limit: u32,
    },
    QueryDocuments {
        collection: String,
        query: Box<relay_core::document_query::DocumentQuery>,
    },
    #[serde(rename = "relayql")]
    RelayQl {
        statement: String,
        scan_limit: u32,
        #[serde(default)]
        parameters: BTreeMap<String, Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u16>,
    },
    #[serde(rename = "relayql_prepare")]
    RelayQlPrepare {
        statement: String,
        scan_limit: u32,
        #[serde(default)]
        parameter_types: BTreeMap<String, RelayQlParameterType>,
        ttl_ms: Option<u32>,
    },
    #[serde(rename = "relayql_execute")]
    RelayQlExecute {
        handle: String,
        #[serde(default)]
        parameters: BTreeMap<String, Value>,
        timeout_ms: Option<u16>,
    },
    #[serde(rename = "relayql_invalidate")]
    RelayQlInvalidate {
        handle: String,
    },
    Transact {
        mutations: Vec<Mutation>,
        idempotency_key: Option<String>,
        #[serde(default)]
        priority: WritePriority,
    },
    Search {
        collection: String,
        request: Box<WireSearchRequest>,
    },
    GraphRag {
        collection: String,
        request: Box<WireGraphRagRequest>,
    },
    GraphQuery {
        collection: String,
        query: Box<WireGraphQuery>,
    },
    GraphMemoryContext {
        query: Box<WireGraphMemoryQuery>,
    },
    IntelligentContext {
        query: Box<WireIntelligentContextQuery>,
    },
    UnifiedAgentContext {
        query: Box<WireUnifiedAgentContextQuery>,
    },
    GraphTransact {
        collection: String,
        mutations: Vec<WireModelMutation>,
        idempotency_key: Option<String>,
        #[serde(default)]
        priority: WritePriority,
    },
    GraphVoiceEvidence {
        collection: String,
        fence: SessionFence,
        reference: String,
    },
    GraphIngestTurn {
        collection: String,
        fence: SessionFence,
        facts: Vec<WireModelMutation>,
        idempotency_key: String,
    },
    GraphReferences {
        collection: String,
        references: Vec<WireGraphReference>,
        valid_at: i64,
        recorded_at: Option<i64>,
    },
    EventHead {},
    Replay {
        after: Option<StreamCursor>,
        #[serde(default)]
        filter: EventFilter,
        limit: u32,
    },
    Subscribe {
        after: Option<StreamCursor>,
        #[serde(default)]
        filter: EventFilter,
    },
    Follow {
        consumer: String,
        after: Option<StreamCursor>,
        resume_token: Option<String>,
        #[serde(default)]
        filter: EventFilter,
    },
    Acknowledge {
        subscription_id: String,
        cursor: StreamCursor,
    },
    TenantDocuments {
        partitions: Vec<String>,
        collection: String,
        id: String,
    },
    Memory {
        request: MemoryRequest,
    },
    PersistentMemory {
        collection: String,
        #[serde(default)]
        scope: MemoryScope,
        request: Box<PersistentMemoryRequest>,
    },
    VoiceManage {
        request: VoiceAction,
    },
    VoiceFinalize {
        fence: SessionFence,
        turn: VoiceTurn,
        lease: Option<String>,
        alignment: Option<Vec<AlignmentPoint>>,
    },
    VoiceOwnedAdvance {
        fence: SessionFence,
        request_id: String,
        lease: String,
    },
    VoiceFramePublish {
        lease: String,
        frame: VoiceFrame,
    },
    VoiceFrames {
        fence: SessionFence,
    },
    VoiceFramesClose {},
    DurableWorkflow {
        collection: String,
        request: Value,
    },
    WorkflowTrigger {
        collection: String,
        request: Value,
    },
    VoiceOpen {
        session_id: String,
        conversation_id: String,
        ttl_seconds: u64,
    },
    VoiceSession {
        session_id: String,
    },
    VoiceAdvance {
        fence: SessionFence,
        request_id: String,
    },
    VoiceInterrupt {
        fence: SessionFence,
        request_id: String,
    },
    VoiceInterruptPlayback {
        fence: SessionFence,
        request_id: String,
        played_ms: u32,
    },
    VoiceCommit {
        fence: SessionFence,
        turn: VoiceTurn,
    },
    VoiceTurn {
        fence: SessionFence,
    },
    VoiceWatch {
        fence: SessionFence,
    },
    VoiceUnwatch {},
    TenantPartitions {
        after: Option<String>,
    },
    TenantReplay {
        partitions: Vec<PartitionOffset>,
        #[serde(default)]
        filter: EventFilter,
    },
    TenantSubscribe {
        partitions: Vec<PartitionOffset>,
        #[serde(default)]
        filter: EventFilter,
    },
    TenantUnsubscribe {},
    ReactiveSubscribe {
        query: Box<WireReactiveQuery>,
        resume_token: Option<String>,
    },
    ReactiveAcknowledge {
        subscription_id: String,
        resume_token: String,
    },
    ReactiveUnsubscribe {},
    Unsubscribe {},
    EphemeralGet {
        key: String,
    },
    EphemeralSet {
        key: String,
        value: Value,
        ttl_ms: u64,
        expected_version: Option<String>,
    },
    EphemeralIncrement {
        key: String,
        by: i64,
        ttl_ms: u64,
    },
    EphemeralAppend {
        key: String,
        suffix: String,
        ttl_ms: u64,
        expected_version: String,
        offset: usize,
    },
    EphemeralSubscribe {},
    EphemeralUnsubscribe {},
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WireError {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<relay_core::GraphOverloadReason>,
    /// Earliest suggested retry of a request refused before execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    Response {
        version: u32,
        request_id: Option<String>,
        result: Value,
    },
    Error {
        version: u32,
        request_id: Option<String>,
        error: WireError,
    },
    Events {
        version: u32,
        subscription_id: String,
        page: EventPage,
    },
    ReactiveChanges {
        version: u32,
        subscription_id: String,
        page: EventPage,
        resume_token: String,
    },
    VoiceFrame {
        version: u32,
        subscription_id: String,
        frame: VoiceFrame,
    },
    VoiceCancelled {
        version: u32,
        subscription_id: String,
        fence: SessionFence,
    },
    TenantEvents {
        version: u32,
        subscription_id: String,
        partitions: Vec<PartitionEvents>,
    },
    EphemeralUpdate {
        version: u32,
        subscription_id: String,
        key: String,
        value: EphemeralValue,
    },
    SubscriptionError {
        version: u32,
        subscription_id: String,
        error: WireError,
    },
}

impl Message {
    pub fn error(request_id: Option<String>, code: impl Into<String>) -> Self {
        Self::Error {
            version: VERSION,
            request_id,
            error: WireError {
                code: code.into(),
                reason: None,
                retry_after_ms: None,
            },
        }
    }

    pub fn rate_limited(request_id: String, retry_after_ms: u64) -> Self {
        Self::Error {
            version: VERSION,
            request_id: Some(request_id),
            error: WireError {
                code: "RATE_LIMITED".into(),
                reason: None,
                retry_after_ms: Some(retry_after_ms),
            },
        }
    }
}
