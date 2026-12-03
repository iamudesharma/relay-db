use super::{SqliteCatalog, credential_role, credential_timestamp};
use crate::{
    Error, Result,
    catalog::{agent_identity::AgentIdentity, records::*},
};
use rusqlite::{Row, TransactionBehavior, params};

impl SqliteCatalog {
    pub(in crate::catalog) fn export(
        &self,
        mut visit: impl FnMut(Record) -> Result<()>,
    ) -> Result<()> {
        macro_rules! rows {
            ($query:literal, $row:ident => $value:expr) => {{
                let mut statement = self.0.prepare($query)?;
                let mut rows = statement.query([])?;
                while let Some($row) = rows.next()? {
                    visit($value)?;
                }
            }};
        }
        rows!("SELECT s.id,s.weight,count(p.id) FROM shards s LEFT JOIN partitions p ON s.id=p.shard_id GROUP BY s.id ORDER BY s.id",
            row => Record::Shard(Shard { id: row.get(0)?, weight: row.get(1)?, partitions: row.get(2)? }));
        rows!("SELECT id FROM tenants ORDER BY id", row => Record::Tenant(row.get(0)?));
        rows!("SELECT tenant_id,id,user_id,shard_id,key_hash FROM partitions ORDER BY tenant_id,id",
        row => Record::Partition(Partition {
            tenant: row.get(0)?, id: row.get(1)?, user: row.get(2)?, shard: row.get(3)?, key_hash: digest(row, 4)?,
        }));
        rows!("SELECT id,tenant_id,partition_id,key_hash,role,collection,expires_at,revoked_at FROM credentials ORDER BY id",
        row => Record::Credential(Credential {
            id: row.get(0)?, tenant: row.get(1)?, partition: row.get(2)?, key_hash: digest(row, 3)?,
            role: credential_role(&row.get::<_, String>(4)?)?, collection: row.get(5)?,
            expires_at: credential_timestamp(row.get(6)?)?, revoked_at: credential_timestamp(row.get(7)?)?,
        }));
        rows!("SELECT tenant_id FROM tenant_purges ORDER BY tenant_id",
            row => Record::Purge(row.get(0)?));
        rows!("SELECT tenant_id,partition_id,source,target FROM partition_moves ORDER BY tenant_id,partition_id",
            row => Record::Move(Move { tenant: row.get(0)?, partition: row.get(1)?, source: row.get(2)?, target: row.get(3)? }));
        rows!("SELECT tenant_id,credential_id,target_partition,collection FROM graph_read_grants ORDER BY tenant_id,credential_id,target_partition,collection",
            row => Record::GraphGrant(GraphGrant { tenant: row.get(0)?, credential: row.get(1)?, partition: row.get(2)?, collection: row.get(3)? }));
        rows!("SELECT credential_id,consumer,filter_hash,stream_id,sequence,cursor,resume_id FROM subscription_checkpoints ORDER BY credential_id,consumer",
            row => Record::Checkpoint(checkpoint(row)?));
        rows!("SELECT tenant_id,partition_id,id,created_at,disabled_at FROM agent_identities ORDER BY tenant_id,partition_id,id",
            row => Record::Agent(AgentIdentity { tenant: row.get(0)?, partition: row.get(1)?, id: row.get(2)?, created_at: row.get(3)?, disabled_at: row.get(4)? }));
        rows!("SELECT credential_id,tenant_id,partition_id,agent_id FROM agent_identity_credentials ORDER BY credential_id",
            row => Record::AgentBinding(AgentBinding { credential: row.get(0)?, tenant: row.get(1)?, partition: row.get(2)?, agent_id: row.get(3)? }));
        rows!("SELECT id,occurred_at,action,tenant,resource,detail FROM admin_audit ORDER BY id",
            row => Record::Audit(Audit { id: row.get(0)?, occurred_at: row.get(1)?, action: row.get(2)?, tenant: row.get(3)?, resource: row.get(4)?, detail: row.get(5)? }));
        rows!("SELECT seq FROM sqlite_sequence WHERE name='admin_audit'",
            row => Record::AuditHighWater(row.get(0)?));
        Ok(())
    }

    pub(in crate::catalog) fn import_from(
        &mut self,
        source: &crate::catalog::native::NativeCatalog,
    ) -> Result<()> {
        let transaction = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if transaction.query_row("SELECT EXISTS(SELECT 1 FROM shards) OR EXISTS(SELECT 1 FROM tenants) OR EXISTS(SELECT 1 FROM admin_audit)", [], |row| row.get::<_, bool>(0))? {
            return Err(Error::Conflict);
        }
        source.export(|record| {
            match record {
                Record::Shard(r) => transaction.execute(
                    "INSERT INTO shards (id, weight) VALUES (?1,?2)",
                    params![r.id, r.weight],
                )?,
                Record::Tenant(id) => {
                    transaction.execute("INSERT INTO tenants VALUES (?1)", [id])?
                }
                Record::Partition(r) => transaction.execute(
                    "INSERT INTO partitions VALUES (?1,?2,?3,?4,?5)",
                    params![r.tenant, r.id, r.user, r.shard, r.key_hash.as_slice()],
                )?,
                Record::Credential(r) => transaction.execute(
                    "INSERT INTO credentials VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    params![
                        r.id,
                        r.tenant,
                        r.partition,
                        r.key_hash.as_slice(),
                        r.role.as_str(),
                        r.collection,
                        sqlite_timestamp(r.expires_at)?,
                        sqlite_timestamp(r.revoked_at)?
                    ],
                )?,
                Record::Purge(id) => {
                    transaction.execute("INSERT INTO tenant_purges VALUES (?1)", [id])?
                }
                Record::Move(r) => transaction.execute(
                    "INSERT INTO partition_moves VALUES (?1,?2,?3,?4)",
                    params![r.tenant, r.partition, r.source, r.target],
                )?,
                Record::GraphGrant(r) => transaction.execute(
                    "INSERT INTO graph_read_grants VALUES (?1,?2,?3,?4)",
                    params![r.tenant, r.credential, r.partition, r.collection],
                )?,
                Record::Checkpoint(r) => transaction.execute(
                    "INSERT INTO subscription_checkpoints VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        r.credential,
                        r.consumer,
                        r.filter_hash,
                        r.cursor.stream_id,
                        r.cursor.sequence,
                        serde_json::to_string(&r.cursor)?,
                        r.nonce
                    ],
                )?,
                Record::Agent(r) => transaction.execute(
                    "INSERT INTO agent_identities VALUES (?1,?2,?3,?4,?5)",
                    params![r.tenant, r.partition, r.id, r.created_at, r.disabled_at],
                )?,
                Record::AgentBinding(r) => transaction.execute(
                    "INSERT INTO agent_identity_credentials VALUES (?1,?2,?3,?4)",
                    params![r.credential, r.tenant, r.partition, r.agent_id],
                )?,
                Record::Audit(r) => transaction.execute(
                    "INSERT INTO admin_audit VALUES (?1,?2,?3,?4,?5,?6)",
                    params![
                        r.id,
                        r.occurred_at,
                        r.action,
                        r.tenant,
                        r.resource,
                        r.detail
                    ],
                )?,
                Record::AuditHighWater(id) => {
                    transaction
                        .execute("DELETE FROM sqlite_sequence WHERE name='admin_audit'", [])?;
                    transaction.execute(
                        "INSERT INTO sqlite_sequence VALUES ('admin_audit',?1)",
                        [id],
                    )?
                }
            };
            Ok(())
        })?;
        transaction.execute(
            "UPDATE signing_key SET key=?1",
            [source.signing_key()?.as_slice()],
        )?;
        transaction.commit()?;
        Ok(())
    }
}

fn digest(row: &Row<'_>, column: usize) -> Result<[u8; 32]> {
    row.get::<_, Vec<u8>>(column)?
        .try_into()
        .map_err(|_| Error::Layout("catalog credential digest has incorrect length".into()))
}

fn checkpoint(row: &Row<'_>) -> Result<SavedCheckpoint> {
    let cursor: crate::StreamCursor = serde_json::from_str(&row.get::<_, String>(5)?)?;
    if cursor.stream_id != row.get::<_, String>(3)? || cursor.sequence != row.get::<_, i64>(4)? {
        return Err(Error::Layout(
            "catalog checkpoint does not match its cursor".into(),
        ));
    }
    Ok(SavedCheckpoint {
        credential: row.get(0)?,
        consumer: row.get(1)?,
        filter_hash: row.get(2)?,
        cursor,
        nonce: row.get(6)?,
    })
}

fn sqlite_timestamp(timestamp: Option<u64>) -> Result<Option<i64>> {
    timestamp
        .map(i64::try_from)
        .transpose()
        .map_err(|_| Error::Layout("catalog credential timestamp exceeds SQLite integers".into()))
}
