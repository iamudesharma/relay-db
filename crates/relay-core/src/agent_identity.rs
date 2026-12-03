use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AgentIdentity {
    pub id: String,
    pub tenant: String,
    pub partition: String,
    pub created_at: i64,
    pub disabled_at: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AgentIdentityPage {
    pub identities: Vec<AgentIdentity>,
    pub next_after: Option<String>,
}

pub(super) const MAX_LIVE_CREDENTIALS: usize = 16;
