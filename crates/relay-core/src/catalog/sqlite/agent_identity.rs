use super::super::agent_identity::{AgentIdentity, AgentIdentityPage, MAX_LIVE_CREDENTIALS};
use super::{SqliteCatalog, audit, issue_in};
use crate::{Error, IssuedCredential, Result, Role, credentials::unix_seconds, storage::Scope};
use rusqlite::{OptionalExtension, TransactionBehavior, params};

pub(super) const MIGRATION: &str = "
    CREATE TABLE agent_identities (
        tenant_id TEXT NOT NULL,
        partition_id TEXT NOT NULL,
        id TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        disabled_at INTEGER,
        PRIMARY KEY (tenant_id, partition_id, id),
        FOREIGN KEY (tenant_id, partition_id) REFERENCES partitions(tenant_id,id) ON DELETE CASCADE
    ) STRICT, WITHOUT ROWID;
    CREATE TABLE agent_identity_credentials (
        credential_id TEXT PRIMARY KEY REFERENCES credentials(id) ON DELETE CASCADE,
        tenant_id TEXT NOT NULL,
        partition_id TEXT NOT NULL,
        agent_id TEXT NOT NULL,
        FOREIGN KEY (tenant_id, partition_id, agent_id)
            REFERENCES agent_identities(tenant_id,partition_id,id) ON DELETE CASCADE
    ) STRICT, WITHOUT ROWID;
    CREATE INDEX agent_credentials_by_identity
        ON agent_identity_credentials(tenant_id, partition_id, agent_id);";

impl SqliteCatalog {
    pub(crate) fn create_agent_identity(
        &mut self,
        scope: Scope,
        adopt: Option<String>,
    ) -> Result<AgentIdentity> {
        let created_at = unix_seconds()? as i64;
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let active_scope = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM partitions p WHERE p.tenant_id=?1 AND p.id=?2
             AND NOT EXISTS(SELECT 1 FROM tenant_purges t WHERE t.tenant_id=p.tenant_id))",
            params![scope.tenant, scope.partition],
            |row| row.get::<_, bool>(0),
        )?;
        if !active_scope {
            return Err(Error::NotFound);
        }

        let adopted = adopt.is_some();
        let id = if let Some(credential) = adopt {
            let existing: Option<bool> = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_identity_credentials b WHERE b.credential_id=c.id)
                 FROM credentials c WHERE c.id=?1 AND c.tenant_id=?2 AND c.partition_id=?3",
                params![credential, scope.tenant, scope.partition],
                |row| row.get(0),
            ).optional()?;
            match existing {
                Some(false) => credential,
                Some(true) => return Err(Error::Conflict),
                None => return Err(Error::NotFound),
            }
        } else {
            let mut bytes = [0; 16];
            getrandom::fill(&mut bytes).map_err(|_| Error::Random)?;
            format!("agent-{}", hex::encode(bytes))
        };

        let inserted = tx.execute(
            "INSERT INTO agent_identities VALUES (?1, ?2, ?3, ?4, NULL)
             ON CONFLICT (tenant_id,partition_id,id) DO NOTHING",
            params![scope.tenant, scope.partition, id, created_at],
        )?;
        if inserted == 0 {
            return Err(Error::Conflict);
        }
        if adopted {
            // The identity ID is also the legacy namespace key. No memory moves.
            tx.execute(
                "INSERT INTO agent_identity_credentials VALUES (?1,?2,?3,?1)",
                params![id, scope.tenant, scope.partition],
            )?;
        }
        audit(
            &tx,
            "agent_identity_create",
            &scope.tenant,
            &id,
            if adopted { "adopted" } else { "" },
        )?;
        tx.commit()?;
        Ok(AgentIdentity {
            id,
            tenant: scope.tenant,
            partition: scope.partition,
            created_at,
            disabled_at: None,
        })
    }

    pub(crate) fn agent_identities(
        &self,
        scope: Scope,
        after: &str,
        limit: u32,
    ) -> Result<AgentIdentityPage> {
        self.partition_shard(&scope.tenant, &scope.partition)?;
        let mut sql = self.0.prepare(
            "SELECT id,created_at,disabled_at FROM agent_identities
             WHERE tenant_id=?1 AND partition_id=?2 AND id>?3 ORDER BY id LIMIT ?4",
        )?;
        let mut identities = sql
            .query_map(
                params![scope.tenant, scope.partition, after, limit + 1],
                |row| {
                    Ok(AgentIdentity {
                        id: row.get(0)?,
                        tenant: scope.tenant.clone(),
                        partition: scope.partition.clone(),
                        created_at: row.get(1)?,
                        disabled_at: row.get(2)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next_after = if identities.len() > limit as usize {
            identities.pop();
            identities.last().map(|identity| identity.id.clone())
        } else {
            None
        };
        Ok(AgentIdentityPage {
            identities,
            next_after,
        })
    }

    pub(crate) fn issue_agent_identity_credential(
        &mut self,
        scope: Scope,
        id: &str,
        role: Role,
        collection: Option<&str>,
        ttl_secs: u64,
    ) -> Result<(IssuedCredential, Vec<String>)> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let enabled = tx
            .query_row(
                "SELECT disabled_at IS NULL FROM agent_identities
             WHERE tenant_id=?1 AND partition_id=?2 AND id=?3",
                params![scope.tenant, scope.partition, id],
                |row| row.get::<_, bool>(0),
            )
            .optional()?
            .ok_or(Error::NotFound)?;
        if !enabled {
            return Err(Error::Forbidden);
        }
        // Revoke elapsed keys before enforcing the cap on active grants. This
        // keeps disabling bounded, including after years of key rotation.
        let expired = {
            let mut prune = tx.prepare(
                "UPDATE credentials SET revoked_at=?4 WHERE revoked_at IS NULL AND expires_at<=?4
                 AND id IN (SELECT credential_id FROM agent_identity_credentials
                            WHERE tenant_id=?1 AND partition_id=?2 AND agent_id=?3) RETURNING id",
            )?;
            prune
                .query_map(
                    params![scope.tenant, scope.partition, id, unix_seconds()? as i64],
                    |row| row.get(0),
                )?
                .collect::<rusqlite::Result<_>>()?
        };
        let active: i64 = tx.query_row(
            "SELECT count(*) FROM agent_identity_credentials b JOIN credentials c ON c.id=b.credential_id
             WHERE b.tenant_id=?1 AND b.partition_id=?2 AND b.agent_id=?3 AND c.revoked_at IS NULL",
            params![scope.tenant, scope.partition, id],
            |row| row.get(0),
        )?;
        if active >= MAX_LIVE_CREDENTIALS as i64 {
            return Err(Error::Overloaded);
        }
        let issued = issue_in(
            &tx,
            &scope.tenant,
            &scope.partition,
            role,
            collection,
            ttl_secs,
        )?;
        tx.execute(
            "INSERT INTO agent_identity_credentials VALUES (?1,?2,?3,?4)",
            params![issued.id, scope.tenant, scope.partition, id],
        )?;
        audit(
            &tx,
            "agent_identity_credential",
            &scope.tenant,
            id,
            &issued.id,
        )?;
        tx.commit()?;
        Ok((issued, expired))
    }

    pub(crate) fn set_agent_identity_enabled(
        &mut self,
        scope: Scope,
        id: &str,
        enabled: bool,
    ) -> Result<Vec<String>> {
        let now = unix_seconds()? as i64;
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = tx
            .query_row(
                "SELECT disabled_at FROM agent_identities
             WHERE tenant_id=?1 AND partition_id=?2 AND id=?3",
                params![scope.tenant, scope.partition, id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()?
            .ok_or(Error::NotFound)?;
        if enabled == previous.is_none() {
            return Ok(vec![]);
        }

        tx.execute(
            "UPDATE agent_identities SET disabled_at=?4 WHERE tenant_id=?1 AND partition_id=?2 AND id=?3",
            params![scope.tenant, scope.partition, id, (!enabled).then_some(now)],
        )?;
        let mut invalidated = vec![];
        if !enabled {
            let mut sql = tx.prepare(
                "UPDATE credentials SET revoked_at=?4 WHERE revoked_at IS NULL AND id IN (
                     SELECT credential_id FROM agent_identity_credentials
                     WHERE tenant_id=?1 AND partition_id=?2 AND agent_id=?3
                 ) RETURNING id",
            )?;
            invalidated = sql
                .query_map(params![scope.tenant, scope.partition, id, now], |row| {
                    row.get(0)
                })?
                .collect::<rusqlite::Result<_>>()?;
        }
        let action = if enabled {
            "agent_identity_enable"
        } else {
            "agent_identity_disable"
        };
        audit(&tx, action, &scope.tenant, id, "")?;
        tx.commit()?;
        Ok(invalidated)
    }
}
