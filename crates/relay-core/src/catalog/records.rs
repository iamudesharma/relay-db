//! Record definitions shared between native persistence and the offline catalog transfer.
use serde::{Deserialize, Serialize};

use crate::{Role, ShardId, StreamCursor};

#[derive(Serialize, Deserialize)]
pub(super) struct Shard {
    pub id: ShardId,
    pub weight: u32,
    pub partitions: u32,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Partition {
    pub tenant: String,
    pub id: String,
    pub user: Option<String>,
    pub shard: ShardId,
    pub key_hash: [u8; 32],
}

#[derive(Serialize, Deserialize)]
pub(super) struct Credential {
    pub id: String,
    pub tenant: String,
    pub partition: String,
    pub key_hash: [u8; 32],
    pub role: Role,
    pub collection: Option<String>,
    pub expires_at: Option<u64>,
    pub revoked_at: Option<u64>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Move {
    pub tenant: String,
    pub partition: String,
    pub source: ShardId,
    pub target: ShardId,
}

#[derive(Serialize, Deserialize)]
pub(super) struct GraphGrant {
    pub tenant: String,
    pub credential: String,
    pub partition: String,
    pub collection: String,
}

#[derive(Serialize, Deserialize)]
pub(super) struct SavedCheckpoint {
    pub credential: String,
    pub consumer: String,
    pub filter_hash: String,
    pub cursor: StreamCursor,
    pub nonce: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct AgentBinding {
    pub credential: String,
    pub tenant: String,
    pub partition: String,
    pub agent_id: String,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Audit {
    pub id: i64,
    pub occurred_at: i64,
    pub action: String,
    pub tenant: String,
    pub resource: String,
    pub detail: String,
}

impl From<Audit> for crate::AuditEntry {
    fn from(entry: Audit) -> Self {
        let Audit {
            id,
            occurred_at,
            action,
            tenant,
            resource,
            detail,
        } = entry;
        Self {
            id,
            occurred_at,
            action,
            tenant,
            resource,
            detail,
        }
    }
}

#[cfg(feature = "sqlite-backend")]
pub(super) enum Record {
    Shard(Shard),
    Tenant(String),
    Partition(Partition),
    Credential(Credential),
    Purge(String),
    Move(Move),
    GraphGrant(GraphGrant),
    Checkpoint(SavedCheckpoint),
    Agent(super::agent_identity::AgentIdentity),
    AgentBinding(AgentBinding),
    Audit(Audit),
    AuditHighWater(i64),
}
