//! Embedded RelayDB API. Keep the database handle in trusted application code.
#![forbid(unsafe_code)]

mod catalog;
mod database;
mod sqlite;
mod storage;
mod worker;

pub use database::{Database, Options, Tenant};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid input: {0}")]
    Invalid(&'static str),
    #[error("authentication failed")]
    Unauthorized,
    #[error("data directory is locked")]
    DataDirInUse,
    #[error("record or shard already exists")]
    Conflict,
    #[error("record or shard does not exist")]
    NotFound,
    #[error("worker queue is full; retry after backoff")]
    Overloaded,
    #[error("storage worker stopped before returning its result")]
    WorkerStopped,
    #[error("invalid database layout: {0}")]
    Layout(String),
    #[error("could not generate a secure API key")]
    Random,
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Document {
    pub id: String,
    pub body: Value,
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
