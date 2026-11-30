//! Versioned JSON request and response envelopes shared by RelayDB transports.
#![forbid(unsafe_code)]

use relay_core::{AlignmentPoint, MemoryRequest, SessionFence, VoiceAction, VoiceFrame, VoiceTurn};
use relay_core::{
    EphemeralValue, EventFilter, EventPage, Mutation, PartitionEvents, PartitionOffset,
    StreamCursor, WritePriority,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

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
    Transact {
        mutations: Vec<Mutation>,
        idempotency_key: Option<String>,
        #[serde(default)]
        priority: WritePriority,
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
            error: WireError { code: code.into() },
        }
    }
}
