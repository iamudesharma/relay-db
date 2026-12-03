use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::{
    DEFAULT_PARTITION, Error, IssuedCredential, Result, Role, ShardId, StreamCursor,
    credentials::{Grant, unix_seconds},
    rebalance::PartitionMove,
    sqlite,
    storage::Scope,
};

use super::{APPLICATION_ID, Route};

mod agent_identity;
#[cfg(feature = "native-storage")]
mod transfer;

pub(super) struct SqliteCatalog(Connection);

impl SqliteCatalog {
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
            APPLICATION_ID,
            !has_shards,
            &[
                "
            CREATE TABLE shards (id INTEGER PRIMARY KEY);
            CREATE TABLE tenants (
                id TEXT PRIMARY KEY,
                shard_id INTEGER NOT NULL REFERENCES shards(id),
                key_hash BLOB NOT NULL UNIQUE
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX tenants_by_shard ON tenants(shard_id);
        ",
                "
            ALTER TABLE tenants RENAME TO tenants_v1;
            CREATE TABLE tenants (id TEXT PRIMARY KEY) STRICT, WITHOUT ROWID;
            CREATE TABLE partitions (
                tenant_id TEXT NOT NULL REFERENCES tenants(id),
                id TEXT NOT NULL,
                user_id TEXT,
                shard_id INTEGER NOT NULL REFERENCES shards(id),
                key_hash BLOB NOT NULL UNIQUE CHECK (length(key_hash) = 32),
                PRIMARY KEY (tenant_id, id)
            ) STRICT, WITHOUT ROWID;
            CREATE INDEX partitions_by_shard ON partitions(shard_id);
            INSERT INTO tenants SELECT id FROM tenants_v1;
            INSERT INTO partitions
                SELECT id, 'default', NULL, shard_id, key_hash FROM tenants_v1;
            DROP TABLE tenants_v1;",
                "
            CREATE TABLE credentials (
                id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                partition_id TEXT NOT NULL,
                key_hash BLOB NOT NULL UNIQUE,
                role TEXT NOT NULL CHECK(role IN ('reader','writer','tenant_reader')),
                collection TEXT,
                expires_at INTEGER,
                revoked_at INTEGER,
                FOREIGN KEY (tenant_id, partition_id) REFERENCES partitions(tenant_id, id)
            ) STRICT, WITHOUT ROWID;
            INSERT INTO credentials
              SELECT lower(hex(substr(key_hash, 1, 16))), tenant_id, id, key_hash, 'writer',
                     NULL, NULL, NULL FROM partitions;
            CREATE TABLE signing_key (key BLOB NOT NULL CHECK(length(key) = 32)) STRICT;
            INSERT INTO signing_key VALUES (randomblob(32));
            CREATE TABLE subscription_checkpoints (
                credential_id TEXT NOT NULL REFERENCES credentials(id),
                consumer TEXT NOT NULL,
                filter_hash TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                sequence INTEGER NOT NULL,
                cursor TEXT NOT NULL,
                resume_id TEXT,
                PRIMARY KEY (credential_id, consumer)
            ) STRICT, WITHOUT ROWID;",
                crate::rebalance::CATALOG_MIGRATION,
                "CREATE TABLE graph_read_grants (
                    tenant_id TEXT NOT NULL,
                    credential_id TEXT NOT NULL REFERENCES credentials(id),
                    target_partition TEXT NOT NULL,
                    collection TEXT NOT NULL,
                    PRIMARY KEY (tenant_id,credential_id,target_partition,collection),
                    FOREIGN KEY (tenant_id,target_partition) REFERENCES partitions(tenant_id,id)
                ) STRICT, WITHOUT ROWID;",
                agent_identity::MIGRATION,
                // Older writers would mutate memory without updating the ordered postings.
                // Advance the catalog contract before any indexed writes can be published.
                "SELECT 1;",
                // Older runtimes cannot resume a native purge or honor its cursor fence.
                "SELECT 1;",
            ],
        )?;
        let mut check = connection.prepare("PRAGMA foreign_key_check")?;
        if check.exists([])? {
            return Err(Error::Layout("catalog contains invalid references".into()));
        }
        drop(check);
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

    pub fn pending_moves(&self) -> Result<Vec<PartitionMove>> {
        let mut statement = self
            .0
            .prepare("SELECT tenant_id, partition_id, source, target FROM partition_moves")?;
        let rows = statement.query_map([], |row| {
            Ok(PartitionMove {
                scope: Scope {
                    tenant: row.get(0)?,
                    partition: row.get(1)?,
                },
                source: row.get(2)?,
                target: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn begin_move(&self, record: &PartitionMove) -> Result<()> {
        self.0.execute(
            "INSERT INTO partition_moves VALUES (?1,?2,?3,?4)",
            params![
                record.scope.tenant,
                record.scope.partition,
                record.source,
                record.target
            ],
        )?;
        Ok(())
    }

    pub fn cut_over(&mut self, record: &PartitionMove) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.execute(
            "UPDATE partitions SET shard_id=?4 WHERE tenant_id=?1 AND id=?2 AND shard_id=?3",
            params![
                record.scope.tenant,
                record.scope.partition,
                record.source,
                record.target
            ],
        )? != 1
        {
            return Err(Error::Conflict);
        }
        audit(
            &tx,
            "partition_move",
            &record.scope.tenant,
            &record.scope.partition,
            &format!("{} to {}", record.source, record.target),
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn finish_move(&self, scope: &Scope) -> Result<()> {
        self.0.execute(
            "DELETE FROM partition_moves WHERE tenant_id=?1 AND partition_id=?2",
            params![scope.tenant, scope.partition],
        )?;
        Ok(())
    }

    pub fn visit_credential_ids(
        &self,
        tenant: &str,
        partition: Option<&str>,
        mut visit: impl FnMut(String),
    ) -> Result<()> {
        let mut statement = self.0.prepare(
            "SELECT id FROM credentials WHERE tenant_id=?1 AND (?2 IS NULL OR partition_id=?2)",
        )?;
        let rows = statement.query_map(params![tenant, partition], |row| row.get(0))?;
        for id in rows {
            visit(id?);
        }
        Ok(())
    }

    pub fn credential_page(
        &self,
        tenant: &str,
        partition: &str,
        after: &str,
        limit: u32,
    ) -> Result<crate::CredentialPage> {
        self.partition_shard(tenant, partition)?;
        let mut query = self.0.prepare(
            "SELECT id, role, collection, expires_at, revoked_at
             FROM credentials
             WHERE tenant_id=?1 AND partition_id=?2 AND id>?3
             ORDER BY id LIMIT ?4",
        )?;
        let rows = query.query_map(params![tenant, partition, after, limit + 1], |row| {
            Ok((
                row.get(0)?,
                row.get::<_, String>(1)?,
                row.get(2)?,
                row.get::<_, Option<i64>>(3)?,
                row.get::<_, Option<i64>>(4)?,
            ))
        })?;
        let mut credentials = Vec::new();
        for row in rows {
            let (id, role, collection, expires_at, revoked_at) = row?;
            credentials.push(crate::CredentialSummary {
                id,
                role: credential_role(&role)?,
                collection,
                expires_at: credential_timestamp(expires_at)?,
                revoked_at: credential_timestamp(revoked_at)?,
            });
        }
        let next_after = if credentials.len() > limit as usize {
            credentials.pop();
            credentials.last().map(|entry| entry.id.clone())
        } else {
            None
        };
        Ok(crate::CredentialPage {
            credentials,
            next_after,
        })
    }

    pub fn next_pending_purge(&self) -> Result<Option<String>> {
        Ok(self
            .0
            .query_row(
                "SELECT tenant_id FROM tenant_purges ORDER BY tenant_id LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn visit_partitions(
        &self,
        tenant: &str,
        mut visit: impl FnMut(String, ShardId) -> Result<()>,
    ) -> Result<()> {
        let mut statement = self
            .0
            .prepare("SELECT id, shard_id FROM partitions WHERE tenant_id=?1 ORDER BY id")?;
        let rows = statement.query_map([tenant], |row| Ok((row.get(0)?, row.get(1)?)))?;
        for row in rows {
            let (partition, shard) = row?;
            visit(partition, shard)?;
        }
        Ok(())
    }

    pub fn begin_purge(&self, tenant: &str) -> Result<()> {
        let changed = self.0.execute(
            "INSERT INTO tenant_purges SELECT id FROM tenants WHERE id=?1
             ON CONFLICT(tenant_id) DO UPDATE SET tenant_id=excluded.tenant_id",
            [tenant],
        )?;
        if changed == 0 {
            return Err(Error::NotFound);
        }
        Ok(())
    }

    pub fn finish_purge(&mut self, tenant: &str) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM subscription_checkpoints WHERE credential_id IN (SELECT id FROM credentials WHERE tenant_id=?1)",
            [tenant],
        )?;
        tx.execute("DELETE FROM admin_audit WHERE tenant=?1", [tenant])?;
        tx.execute("DELETE FROM graph_read_grants WHERE tenant_id=?1", [tenant])?;
        tx.execute("DELETE FROM credentials WHERE tenant_id=?1", [tenant])?;
        tx.execute("DELETE FROM partitions WHERE tenant_id=?1", [tenant])?;
        tx.execute("DELETE FROM tenant_purges WHERE tenant_id=?1", [tenant])?;
        tx.execute("DELETE FROM tenants WHERE id=?1", [tenant])?;
        audit(&tx, "tenant_purge", "", "", "")?;
        tx.commit()?;
        Ok(())
    }

    pub fn record_admin(
        &self,
        action: &str,
        tenant: &str,
        resource: &str,
        detail: &str,
    ) -> Result<()> {
        audit(&self.0, action, tenant, resource, detail)
    }

    pub fn set_weight(&mut self, shard: ShardId, weight: u32) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.execute(
            "UPDATE shards SET weight=?2 WHERE id=?1",
            params![shard, weight],
        )? != 1
        {
            return Err(Error::NotFound);
        }
        audit(
            &tx,
            "shard_weight",
            "",
            &shard.to_string(),
            &weight.to_string(),
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn placement(&self) -> Result<Vec<crate::ShardPlacement>> {
        let mut statement = self.0.prepare(
            "SELECT s.id,s.weight,count(p.id) FROM shards s
             LEFT JOIN partitions p ON p.shard_id=s.id GROUP BY s.id ORDER BY s.id",
        )?;
        let rows = statement.query_map([], |row| {
            Ok(crate::ShardPlacement {
                shard: row.get(0)?,
                weight: row.get(1)?,
                partitions: row.get(2)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn agent_token_issued(
        &self,
        credential: &str,
        scopes: &str,
        expires_at: u64,
    ) -> Result<()> {
        let route = self.authenticate_id(credential)?;
        let detail = serde_json::to_string(&serde_json::json!({
            "scopes": scopes.split_ascii_whitespace().collect::<Vec<_>>(),
            "expires_at": expires_at,
        }))?;
        audit(
            &self.0,
            "agent_token_issue",
            &route.tenant,
            credential,
            &detail,
        )
    }

    pub fn audit_entries(&self, after: i64, limit: u32) -> Result<Vec<crate::AuditEntry>> {
        let mut statement = self.0.prepare(
            "SELECT id,occurred_at,action,tenant,resource,detail FROM admin_audit
             WHERE id>?1 ORDER BY id LIMIT ?2",
        )?;
        let rows = statement.query_map(params![after, limit], |row| {
            Ok(crate::AuditEntry {
                id: row.get(0)?,
                occurred_at: row.get(1)?,
                action: row.get(2)?,
                tenant: row.get(3)?,
                resource: row.get(4)?,
                detail: row.get(5)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn provision(&mut self, tenant: &str) -> Result<(ShardId, String)> {
        let transaction = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = transaction.execute(
            "INSERT INTO tenants (id) VALUES (?1) ON CONFLICT(id) DO NOTHING",
            [tenant],
        )?;
        if changed == 0 {
            return Err(Error::Conflict);
        }
        Self::insert_partition(transaction, tenant, DEFAULT_PARTITION, None)
    }

    pub fn provision_partition(
        &mut self,
        tenant: &str,
        partition: &str,
        user: &str,
    ) -> Result<(ShardId, String)> {
        let transaction = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !transaction.query_row(
            "SELECT EXISTS (SELECT 1 FROM tenants WHERE id = ?1 AND id NOT IN (SELECT tenant_id FROM tenant_purges))",
            [tenant],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(Error::NotFound);
        }
        Self::insert_partition(transaction, tenant, partition, Some(user))
    }

    fn insert_partition(
        transaction: Transaction<'_>,
        tenant: &str,
        partition: &str,
        user: Option<&str>,
    ) -> Result<(ShardId, String)> {
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|_| Error::Random)?;
        let token = hex::encode(secret);
        let hash = Sha256::digest(token.as_bytes());
        let shard = transaction.query_row(
            "SELECT s.id FROM shards s LEFT JOIN partitions p ON p.shard_id = s.id
             GROUP BY s.id ORDER BY 1.0 * count(p.id) / s.weight, s.id LIMIT 1",
            [],
            |row| row.get(0),
        )?;
        let changed = transaction.execute(
            "INSERT INTO partitions (tenant_id, id, user_id, shard_id, key_hash)
             VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(tenant_id, id) DO NOTHING",
            params![tenant, partition, user, shard, hash.as_slice()],
        )?;
        if changed == 0 {
            return Err(Error::Conflict);
        }
        transaction.execute(
            "INSERT INTO credentials VALUES (?1, ?2, ?3, ?4, 'writer', NULL, NULL, NULL)",
            params![hex::encode(&hash[..16]), tenant, partition, hash.as_slice()],
        )?;
        transaction.commit()?;
        Ok((shard, token))
    }

    pub fn authenticate(&self, hash: [u8; 32]) -> Result<Route> {
        self.route("c.key_hash", &hash.as_slice())
    }

    pub fn authenticate_id(&self, id: &str) -> Result<Route> {
        self.route("c.id", &id)
    }

    fn route(&self, column: &str, key: &dyn rusqlite::ToSql) -> Result<Route> {
        let query = format!(
            "SELECT c.tenant_id, c.partition_id, p.user_id, p.shard_id,
                    c.id, c.role, c.collection, c.expires_at, a.id
             FROM credentials c JOIN partitions p
                ON p.tenant_id=c.tenant_id AND p.id=c.partition_id
             LEFT JOIN agent_identity_credentials b ON b.credential_id=c.id
             LEFT JOIN agent_identities a
                ON a.tenant_id=c.tenant_id AND a.partition_id=c.partition_id AND a.id=b.agent_id
             WHERE {column}=?1 AND c.revoked_at IS NULL
               AND (b.agent_id IS NULL OR (a.id IS NOT NULL AND a.disabled_at IS NULL))
               AND c.tenant_id NOT IN (SELECT tenant_id FROM tenant_purges)
               AND (c.expires_at IS NULL OR c.expires_at > ?2)"
        );
        let now = unix_seconds()? as i64;
        let (tenant, partition, user, shard, id, role, collection, expiry, agent_id) = self
            .0
            .query_row(&query, params![key, now], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get::<_, String>(5)?,
                    r.get(6)?,
                    r.get::<_, Option<i64>>(7)?,
                    r.get(8)?,
                ))
            })
            .optional()?
            .ok_or(Error::Unauthorized)?;
        let role = credential_role(&role)?;
        Ok(Route {
            tenant,
            partition,
            user,
            shard,
            grant: Grant {
                id,
                agent_id,
                role,
                collection,
                expires_at: expiry.map(|expiry| expiry as u64),
            },
        })
    }

    pub fn issue(
        &mut self,
        tenant: &str,
        partition: &str,
        role: Role,
        collection: Option<&str>,
        ttl_secs: u64,
    ) -> Result<IssuedCredential> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let issued = issue_in(&tx, tenant, partition, role, collection, ttl_secs)?;
        tx.commit()?;
        Ok(issued)
    }

    pub fn revoke(&mut self, id: &str) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let tenant = tx.query_row(
            "UPDATE credentials SET revoked_at=coalesce(revoked_at,?2) WHERE id=?1 RETURNING tenant_id",
            params![id, unix_seconds()? as i64],
            |row| row.get::<_, String>(0),
        ).optional()?.ok_or(Error::NotFound)?;
        audit(&tx, "credential_revoke", &tenant, id, "")?;
        tx.commit()?;
        Ok(())
    }

    pub fn root_identity(&self) -> Result<[u8; 16]> {
        let mut hasher = Sha256::new();
        hasher.update(b"relaydb-legacy-root-identity-v1");
        hasher.update(self.signing_key()?);
        let digest = hasher.finalize();
        let mut identity = [0; 16];
        identity.copy_from_slice(&digest[..16]);
        Ok(identity)
    }

    #[cfg(feature = "native-storage")]
    pub fn rotate_signing_key(&self) -> Result<()> {
        self.0
            .execute("UPDATE signing_key SET key=randomblob(32)", [])?;
        Ok(())
    }

    pub fn signing_key(&self) -> Result<[u8; 32]> {
        let data: Vec<u8> = self
            .0
            .query_row("SELECT key FROM signing_key", [], |r| r.get(0))?;
        data.try_into()
            .map_err(|_| Error::Layout("invalid signing key".into()))
    }

    pub fn partitions(&self, tenant: &str, after: &str) -> Result<Vec<(String, ShardId)>> {
        let mut query = self.0.prepare(
            "SELECT id, shard_id FROM partitions WHERE tenant_id=?1 AND id>?2 ORDER BY id LIMIT 32",
        )?;
        let rows = query.query_map(params![tenant, after], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn partition_shard(&self, tenant: &str, partition: &str) -> Result<ShardId> {
        self.0
            .query_row(
                "SELECT shard_id FROM partitions WHERE tenant_id=?1 AND id=?2",
                params![tenant, partition],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(Error::NotFound)
    }

    #[cfg(feature = "native-multimodel")]
    pub fn set_graph_catalog_access(
        &mut self,
        tenant: &str,
        credential: &str,
        partition: &str,
        collection: &str,
        allow: bool,
    ) -> Result<()> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = if allow {
            let allowed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM credentials WHERE tenant_id=?1 AND id=?2
                 AND (collection IS NULL OR collection=?3) AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at>?4))
                 AND EXISTS(SELECT 1 FROM partitions WHERE tenant_id=?1 AND id=?5)",
                params![tenant, credential, collection, unix_seconds()? as i64, partition], |row| row.get(0))?;
            if !allowed {
                return Err(Error::NotFound);
            }
            tx.execute(
                "INSERT OR IGNORE INTO graph_read_grants VALUES (?1,?2,?3,?4)",
                params![tenant, credential, partition, collection],
            )?
        } else {
            tx.execute("DELETE FROM graph_read_grants WHERE tenant_id=?1 AND credential_id=?2 AND target_partition=?3 AND collection=?4",
                params![tenant,credential,partition,collection])?
        };
        if changed > 0 {
            audit(
                &tx,
                if allow {
                    "graph_catalog_grant"
                } else {
                    "graph_catalog_revoke"
                },
                tenant,
                credential,
                &serde_json::to_string(&(partition, collection))?,
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    #[cfg(feature = "native-multimodel")]
    pub fn check_graph_catalog_access(
        &self,
        tenant: &str,
        credential: &str,
        partitions: &[String],
        collection: &str,
    ) -> Result<()> {
        let mut statement=self.0.prepare_cached("SELECT 1 FROM graph_read_grants WHERE tenant_id=?1 AND credential_id=?2 AND target_partition=?3 AND collection=?4")?;
        for partition in partitions {
            if !statement.exists(params![tenant, credential, partition, collection])? {
                return Err(Error::Forbidden);
            }
        }
        Ok(())
    }

    pub fn checkpoint(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
    ) -> Result<Option<StreamCursor>> {
        let saved: Option<(String,String)> = self.0.query_row(
            "SELECT filter_hash, cursor FROM subscription_checkpoints WHERE credential_id=?1 AND consumer=?2",
            params![credential, consumer], |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?;
        match saved {
            Some((hash, cursor)) if hash == filter_hash => Ok(Some(serde_json::from_str(&cursor)?)),
            Some(_) => Err(Error::Conflict),
            None => Ok(None),
        }
    }

    pub fn save_checkpoint(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
        cursor: &StreamCursor,
    ) -> Result<(StreamCursor, String)> {
        let existing = self.checkpoint(credential, consumer, filter_hash)?;
        let mut cursor = cursor.clone();
        if let Some(existing) = &existing
            && existing.stream_id == cursor.stream_id
            && existing.sequence >= cursor.sequence
        {
            cursor = existing.clone();
        }
        if existing.is_none() {
            let count: u32 = self.0.query_row(
                "SELECT count(*) FROM subscription_checkpoints WHERE credential_id=?1",
                [credential],
                |r| r.get(0),
            )?;
            if count >= 128 {
                return Err(Error::Overloaded);
            }
        }
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(|_| Error::Random)?;
        let nonce = hex::encode(bytes);
        self.0.execute(
            "INSERT INTO subscription_checkpoints VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(credential_id, consumer) DO UPDATE SET stream_id=excluded.stream_id,
                 sequence=excluded.sequence, cursor=excluded.cursor, resume_id=excluded.resume_id",
            params![
                credential,
                consumer,
                filter_hash,
                cursor.stream_id,
                cursor.sequence,
                serde_json::to_string(&cursor)?,
                nonce
            ],
        )?;
        Ok((cursor, nonce))
    }

    pub fn consume_resume(
        &self,
        credential: &str,
        consumer: &str,
        filter_hash: &str,
        nonce: &str,
    ) -> Result<()> {
        let changed = self.0.execute(
            "UPDATE subscription_checkpoints SET resume_id=NULL
             WHERE credential_id=?1 AND consumer=?2 AND filter_hash=?3 AND resume_id=?4",
            params![credential, consumer, filter_hash, nonce],
        )?;
        if changed != 1 {
            return Err(Error::Unauthorized);
        }
        Ok(())
    }
}

fn credential_role(role: &str) -> Result<Role> {
    match role {
        "writer" => Ok(Role::Writer),
        "reader" => Ok(Role::Reader),
        "tenant_reader" => Ok(Role::TenantReader),
        _ => Err(Error::Layout("stored credential has unknown role".into())),
    }
}

fn credential_timestamp(timestamp: Option<i64>) -> Result<Option<u64>> {
    timestamp
        .map(u64::try_from)
        .transpose()
        .map_err(|_| Error::Layout("stored credential has an invalid timestamp".into()))
}

fn issue_in(
    db: &Connection,
    tenant: &str,
    partition: &str,
    role: Role,
    collection: Option<&str>,
    ttl_secs: u64,
) -> Result<IssuedCredential> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| Error::Random)?;
    let api_key = hex::encode(bytes);
    let hash = Sha256::digest(api_key.as_bytes());
    let id = hex::encode(&hash[..16]);
    let expires_at = unix_seconds()? + ttl_secs;
    let changed = db.execute(
        "INSERT INTO credentials (id, tenant_id, partition_id, key_hash, role, collection, expires_at)
         SELECT ?1, tenant_id, id, ?4, ?5, ?6, ?7 FROM partitions WHERE tenant_id=?2 AND id=?3
         AND tenant_id NOT IN (SELECT tenant_id FROM tenant_purges)",
        params![id, tenant, partition, hash.as_slice(), role.as_str(), collection, expires_at as i64],
    )?;
    if changed == 0 {
        return Err(Error::NotFound);
    }
    audit(db, "credential_issue", tenant, &id, role.as_str())?;
    Ok(IssuedCredential {
        id,
        api_key,
        expires_at,
    })
}

fn audit(db: &Connection, action: &str, tenant: &str, resource: &str, detail: &str) -> Result<()> {
    db.execute("INSERT INTO admin_audit(occurred_at,action,tenant,resource,detail) VALUES (?1,?2,?3,?4,?5)",
        params![unix_seconds()? as i64, action, tenant, resource, detail])?;
    Ok(())
}
