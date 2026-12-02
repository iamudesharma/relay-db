use super::*;
use crate::catalog::agent_identity::{AgentIdentity, AgentIdentityPage, MAX_LIVE_CREDENTIALS};

impl NativeCatalog {
    pub(in crate::catalog) fn create_agent_identity(
        &mut self,
        scope: Scope,
        adopt: Option<String>,
    ) -> Result<AgentIdentity> {
        self.require_active_partition(&scope.tenant, &scope.partition)?;
        let credential = if let Some(id) = &adopt {
            let credential = self
                .credential(id)?
                .filter(|credential| {
                    credential.tenant == scope.tenant && credential.partition == scope.partition
                })
                .ok_or(Error::NotFound)?;
            if self.binding(id)?.is_some() {
                return Err(Error::Conflict);
            }
            Some(credential)
        } else {
            None
        };
        let id = match adopt {
            Some(id) => id,
            None => format!("agent-{}", hex::encode(random_bytes::<16>()?)),
        };
        let identity_key = key(AGENT, &[&scope.tenant, &scope.partition, &id]);
        if self.exists(&identity_key)? {
            return Err(Error::Conflict);
        }
        let identity = AgentIdentity {
            id,
            tenant: scope.tenant,
            partition: scope.partition,
            created_at: unix_seconds()? as i64,
            disabled_at: None,
        };
        let mut batch = WriteBatch::new();
        put(&mut batch, identity_key, &identity)?;
        if let Some(credential) = &credential {
            let binding = AgentBinding {
                credential: credential.id.clone(),
                tenant: identity.tenant.clone(),
                partition: identity.partition.clone(),
                agent_id: identity.id.clone(),
            };
            put_binding(&mut batch, &binding, credential.revoked_at.is_none())?;
        }
        self.stage_audit(
            &mut batch,
            "agent_identity_create",
            &identity.tenant,
            &identity.id,
            if credential.is_some() { "adopted" } else { "" },
        )?;
        self.commit(batch)?;
        Ok(identity)
    }

    pub(in crate::catalog) fn agent_identities(
        &self,
        scope: Scope,
        after: &str,
        limit: u32,
    ) -> Result<AgentIdentityPage> {
        self.partition_shard(&scope.tenant, &scope.partition)?;
        let mut identities = page(
            &self.engine.snapshot(),
            &key(AGENT, &[&scope.tenant, &scope.partition]),
            Some(key(AGENT, &[&scope.tenant, &scope.partition, after])),
            limit as usize + 1,
        )?
        .into_iter()
        .map(|(_, value)| decode::<AgentIdentity>(&value))
        .collect::<Result<Vec<_>>>()?;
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

    pub(in crate::catalog) fn issue_agent_identity_credential(
        &mut self,
        scope: Scope,
        id: &str,
        role: Role,
        collection: Option<&str>,
        ttl_secs: u64,
    ) -> Result<(IssuedCredential, Vec<String>)> {
        let identity = self.identity(&scope, id)?;
        if identity.disabled_at.is_some() {
            return Err(Error::Forbidden);
        }
        let active = self.active_credentials(&scope, id)?;
        let mut batch = WriteBatch::new();
        let now = unix_seconds()?;
        let mut expired = Vec::new();
        let mut live_count = 0;
        for mut credential in active {
            if credential.expires_at.is_some_and(|expiry| expiry <= now) {
                self.stage_revoke(&mut batch, &mut credential, now)?;
                expired.push(credential.id);
            } else {
                live_count += 1;
            }
        }
        if live_count >= MAX_LIVE_CREDENTIALS {
            return Err(Error::Overloaded);
        }
        let issued = self.stage_issue(&mut batch, &scope, role, collection, ttl_secs)?;
        put_binding(
            &mut batch,
            &AgentBinding {
                credential: issued.id.clone(),
                tenant: scope.tenant.clone(),
                partition: scope.partition.clone(),
                agent_id: id.to_owned(),
            },
            true,
        )?;
        self.stage_audits(
            &mut batch,
            &[
                ("credential_issue", &scope.tenant, &issued.id, role.as_str()),
                ("agent_identity_credential", &scope.tenant, id, &issued.id),
            ],
        )?;
        self.commit(batch)?;
        Ok((issued, expired))
    }

    pub(in crate::catalog) fn set_agent_identity_enabled(
        &mut self,
        scope: Scope,
        id: &str,
        enabled: bool,
    ) -> Result<Vec<String>> {
        let mut identity = self.identity(&scope, id)?;
        if enabled == identity.disabled_at.is_none() {
            return Ok(Vec::new());
        }
        let now = unix_seconds()?;
        identity.disabled_at = (!enabled).then_some(now as i64);
        let mut batch = WriteBatch::new();
        put(
            &mut batch,
            key(AGENT, &[&scope.tenant, &scope.partition, id]),
            &identity,
        )?;
        let mut invalidated = Vec::new();
        if !enabled {
            for mut credential in self.active_credentials(&scope, id)? {
                self.stage_revoke(&mut batch, &mut credential, now)?;
                invalidated.push(credential.id);
            }
        }
        self.stage_audit(
            &mut batch,
            if enabled {
                "agent_identity_enable"
            } else {
                "agent_identity_disable"
            },
            &scope.tenant,
            id,
            "",
        )?;
        self.commit(batch)?;
        Ok(invalidated)
    }

    fn identity(&self, scope: &Scope, id: &str) -> Result<AgentIdentity> {
        self.get(&key(AGENT, &[&scope.tenant, &scope.partition, id]))?
            .ok_or(Error::NotFound)
    }

    fn active_credentials(&self, scope: &Scope, id: &str) -> Result<Vec<Credential>> {
        let entries = self
            .engine
            .snapshot()
            .scan_prefix(
                &key(
                    ACTIVE_AGENT_CREDENTIAL,
                    &[&scope.tenant, &scope.partition, id],
                ),
                MAX_LIVE_CREDENTIALS + 1,
            )
            .map_err(map_native)?;
        if entries.len() > MAX_LIVE_CREDENTIALS {
            return Err(invalid_catalog());
        }
        entries
            .into_iter()
            .map(|(_, value)| {
                self.credential(&decode::<String>(&value)?)?
                    .filter(|credential| credential.revoked_at.is_none())
                    .ok_or_else(invalid_catalog)
            })
            .collect()
    }
}

pub(super) fn put_binding(
    batch: &mut WriteBatch,
    binding: &AgentBinding,
    active: bool,
) -> Result<()> {
    put(batch, key(BINDING, &[&binding.credential]), binding)?;
    if active {
        put(batch, active_key(binding), &binding.credential)?;
    }
    Ok(())
}
