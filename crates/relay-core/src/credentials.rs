use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Writer,
    Reader,
    TenantReader,
}

impl Role {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Writer => "writer",
            Self::Reader => "reader",
            Self::TenantReader => "tenant_reader",
        }
    }
}

pub struct IssuedCredential {
    pub id: String,
    pub api_key: String,
    pub expires_at: u64,
}

#[derive(Clone)]
pub(crate) struct Grant {
    pub id: String,
    pub role: Role,
    pub collection: Option<String>,
    pub expires_at: Option<u64>,
}

pub(crate) fn unix_seconds() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| Error::Invalid("clock precedes the Unix epoch"))
}
