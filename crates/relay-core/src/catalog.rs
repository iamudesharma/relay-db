use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::{Error, Result, ShardId, sqlite};

pub(crate) struct Catalog(Connection);

impl Catalog {
    pub fn open(root: &Path) -> Result<Self> {
        let path = root.join("catalog.db");
        let shards = root.join("shards");
        let has_shards = shards.try_exists()? && shards.read_dir()?.next().transpose()?.is_some();
        if has_shards && !path.try_exists()? {
            return Err(Error::Layout(
                "catalog is absent while shard directories exist".into(),
            ));
        }

        let mut connection = sqlite::open_writer(&path)?;
        sqlite::initialize(
            &mut connection,
            0x52444341,
            !has_shards,
            "
            CREATE TABLE shards (id INTEGER PRIMARY KEY);
            CREATE TABLE tenants (
                id TEXT PRIMARY KEY,
                shard_id INTEGER NOT NULL REFERENCES shards(id),
                key_hash BLOB NOT NULL UNIQUE
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX tenants_by_shard ON tenants(shard_id);
        ",
        )?;
        Ok(Self(connection))
    }

    pub fn shard_ids(&self) -> Result<Vec<ShardId>> {
        let mut statement = self.0.prepare("SELECT id FROM shards ORDER BY id")?;
        let rows = statement.query_map([], |row| row.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn publish_shard(&self, id: ShardId) -> Result<()> {
        self.0
            .execute("INSERT INTO shards (id) VALUES (?1)", [id])?;
        Ok(())
    }

    pub fn provision(&mut self, tenant: &str) -> Result<(ShardId, String)> {
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|_| Error::Random)?;
        let token = hex::encode(secret);
        let hash = Sha256::digest(token.as_bytes());
        let transaction = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let shard = transaction.query_row(
            "SELECT s.id FROM shards s LEFT JOIN tenants t ON t.shard_id = s.id
             GROUP BY s.id ORDER BY count(t.id), s.id LIMIT 1",
            [],
            |row| row.get(0),
        )?;
        let changed = transaction.execute(
            "INSERT INTO tenants (id, shard_id, key_hash) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO NOTHING",
            params![tenant, shard, hash.as_slice()],
        )?;
        if changed == 0 {
            return Err(Error::Conflict);
        }
        transaction.commit()?;
        Ok((shard, token))
    }

    pub fn authenticate(&self, hash: [u8; 32]) -> Result<(String, ShardId)> {
        self.0
            .query_row(
                "SELECT id, shard_id FROM tenants WHERE key_hash = ?1",
                [hash.as_slice()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
            .ok_or(Error::Unauthorized)
    }
}

pub(crate) fn shard_path(root: &Path, id: ShardId) -> PathBuf {
    root.join("shards")
        .join(format!("shard-{id:06}"))
        .join("data.db")
}
